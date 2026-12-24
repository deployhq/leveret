require 'bunny'
require 'json'
require 'logger'
require 'monitor'
# Queue, Worker and DelayQueue all `extend Forwardable`, but nothing required it. Loading the gem
# standalone (its own spec suite) therefore failed with an uninitialized-constant error; under
# Rails it only ever worked because ActiveSupport happens to require forwardable first.
require 'forwardable'
# Worker#run_before_child_exit_hook bounds the host application's hook. Required explicitly
# rather than relying on bunny pulling it in transitively.
require 'timeout'

require 'leveret/configuration'
require 'leveret/delay_queue'
require 'leveret/job'
require 'leveret/log_formatter'
require 'leveret/message'
require 'leveret/parameters'
require 'leveret/queue'
require 'leveret/result_handler'
require 'leveret/worker'
require "leveret/version"

# Top level module, contains things that are required globally by Leveret, such as configuration,
# the RabbitMQ channel and the logger.
module Leveret
  # Raised by {Leveret.confirm_own_publishes!} when RabbitMQ may not have everything this process published.
  PublishNotConfirmed = Class.new(StandardError)

  # See {.synchronize}. A constant, so it exists before any thread can reach for it.
  LOCK = Monitor.new
  private_constant :LOCK

  class << self
    # @!attribute [w] configuration
    #   @return [Configuration] Set a totally new configuration object
    attr_writer :configuration

    # @return [Configuration] The current configuration of Leveret
    def configuration
      @configuration ||= Configuration.new
    end

    # Allows leveret to be configured via a block
    #
    # @see Configuration Attributes that can be configured
    # @yield [config] The current configuration object
    def configure
      yield(configuration) if block_given?
    end

    # Runs the block holding the lock that every declaration on Leveret's channel, and every memoized AMQP object,
    # is made under. A synchronous AMQP method (queue.declare, exchange.declare, queue.bind) sends a frame and then
    # takes the next reply the channel receives, and Bunny does not serialize them, so two threads declaring at once
    # take each other's replies: a thread waiting for queue.declare-ok got exchange.declare-ok and raised
    # NoMethodError (undefined method 'queue'). A Rails app enqueues from every Puma thread, and each queue is
    # declared on first use, so this hit whenever two requests enqueued at once right after a restart.
    # Reentrant: {Queue} declares under it and calls {.exchange}, which calls {.channel}. Safe across fork: Ruby
    # releases, in the child, a lock held by a thread that does not exist there.
    def synchronize(&block)
      LOCK.synchronize(&block)
    end

    # Connect to the RabbitMQ exchange that Leveret uses, used by the {Queue} for publishing and subscribing, not
    # recommended for general use.
    #
    # @see http://reference.rubybunny.info/Bunny/Exchange.html Bunny documentation
    # @return [Bunny::Exchange] RabbitMQ exchange
    def exchange
      # Without the lock once made, so a publish never waits behind another queue's first declaration. A forked
      # child takes the locked path, where drop_inherited_connection! replaces the parent's objects.
      exchange = @exchange
      return exchange if exchange && @connection_pid == Process.pid

      synchronize do
        drop_inherited_connection!
        @exchange ||= channel.exchange(Leveret.configuration.exchange_name, type: :direct, durable: true,
          auto_delete: false)
      end
    end

    # Connect to the RabbitMQ channel that {Queue} and {Worker} both use. This channel is not thread safe, so should
    # be reinitialized if necessary. Not recommended for general use.
    #
    # @see http://reference.rubybunny.info/Bunny/Channel.html Bunny documentation
    # @return [Bunny::Channel] RabbitMQ chanel
    def channel
      synchronize do
        drop_inherited_connection!
        @channel ||= begin
          chan = mq_connection.create_channel
          chan.prefetch(configuration.concurrent_fork_count)
          chan.confirm_select if @confirm_publishes
          chan
        end
      end
    end

    def delay_queue
      synchronize do
        drop_inherited_connection!
        @delay_queue ||= Leveret::DelayQueue.new
      end
    end

    # Forget every AMQP object this process holds, so the next use connects afresh. Never closes them: in a forked
    # child they belong to the parent, and closing writes on the parent's socket.
    def reset_connection!
      synchronize do
        @mq_connection = nil
        @connection_pid = nil
        @channel = nil
        @exchange = nil
        @delay_queue = nil
        @connection_recovered = false
      end
    end

    # Used by a Worker child before it runs its job: everything this process publishes from now on is confirmed by
    # the broker, and {.confirm_own_publishes!} checks it all arrived before the job is acknowledged.
    def confirm_publishes!
      reset_connection!
      @confirm_publishes = true
    end

    # Wait until RabbitMQ has confirmed everything this process published on its own channel. Raises
    # {PublishNotConfirmed} if it refused a message, or if the connection was recovered at any point since the
    # channel opened: Bunny's recovery forgets which publishes were unconfirmed (and one made around the recovery may
    # never be tracked), so nothing published on it can be trusted. Checked before and after the wait, because a
    # recovery can also start during it. Bounded by Bunny's continuation timeout (+Timeout::Error+).
    def confirm_own_publishes!
      return unless @confirm_publishes && @channel && @connection_pid == Process.pid

      raise PublishNotConfirmed, 'the connection was recovered after publishing' if @connection_recovered
      confirmed = @channel.wait_for_confirms
      raise PublishNotConfirmed, 'the connection was recovered after publishing' if @connection_recovered
      raise PublishNotConfirmed, 'RabbitMQ refused a message' unless confirmed
    end

    # Close the connection this process opened. Leaves a connection inherited from a parent alone (closing it would
    # write on the parent's socket). Says nothing about delivery; see {.confirm_own_publishes!}.
    def close_own_connection!
      connection = synchronize do
        next unless @mq_connection && @connection_pid == Process.pid

        @mq_connection.tap { reset_connection! }
      end
      connection&.close
    end

    # Logger used throughout Leveret, see {Configuration} for config options.
    #
    # @return [Logger] Standard ruby logger
    def log
      @log ||= Logger.new(configuration.log_file).tap do |log|
        log.level = configuration.log_level
        log.progname = 'Leveret'
        log.formatter = Leveret::LogFormatter.new
      end
    end

    private

    def mq_connection
      drop_inherited_connection!
      @mq_connection ||= begin
        conn = Bunny.new(configuration.amqp)
        if @confirm_publishes
          # Any recovery at all: a recovery clears Bunny's list of unconfirmed publishes, and a publish made while it
          # starts may not be on that list in the first place, so its state cannot tell what was lost.
          conn.before_recovery_attempt_starts { @connection_recovered = true }
        end
        conn.start
        @connection_pid = Process.pid
        conn
      end
    end

    # A forked process inherits its parent's connection, channel and exchange objects, which all write on the
    # parent's socket. Over TLS that cannot work even once: the encryption state lives in each process's memory, so
    # the first write from a child corrupts the stream and the broker drops the parent's connection (redelivering
    # every message it had not acknowledged). Any fork, not only Worker's (the host application may fork too), gets
    # its own connection on first use instead.
    def drop_inherited_connection!
      reset_connection! if @connection_pid && @connection_pid != Process.pid
    end
  end
end
