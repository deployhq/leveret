require 'bunny'
require 'json'
require 'logger'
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

    # Connect to the RabbitMQ exchange that Leveret uses, used by the {Queue} for publishing and subscribing, not
    # recommended for general use.
    #
    # @see http://reference.rubybunny.info/Bunny/Exchange.html Bunny documentation
    # @return [Bunny::Exchange] RabbitMQ exchange
    def exchange
      drop_inherited_connection!
      @exchange ||= channel.exchange(Leveret.configuration.exchange_name, type: :direct, durable: true,
        auto_delete: false)
    end

    # Connect to the RabbitMQ channel that {Queue} and {Worker} both use. This channel is not thread safe, so should
    # be reinitialized if necessary. Not recommended for general use.
    #
    # @see http://reference.rubybunny.info/Bunny/Channel.html Bunny documentation
    # @return [Bunny::Channel] RabbitMQ chanel
    def channel
      drop_inherited_connection!
      @channel ||= begin
        chan = mq_connection.create_channel
        chan.prefetch(configuration.concurrent_fork_count)
        chan
      end
    end

    def delay_queue
      drop_inherited_connection!
      @delay_queue ||= Leveret::DelayQueue.new
    end

    # Forget every AMQP object this process holds, so the next use connects afresh. Never closes them: in a forked
    # child they belong to the parent, and closing writes on the parent's socket.
    def reset_connection!
      @mq_connection = nil
      @connection_pid = nil
      @channel = nil
      @exchange = nil
      @delay_queue = nil
    end

    # Close the connection this process opened, waiting for the broker to confirm, so anything it published has
    # reached the broker. Leaves a connection inherited from a parent alone (closing it would write on the parent's
    # socket). Used by a Worker child before it reports its result.
    def close_own_connection!
      return unless @mq_connection && @connection_pid == Process.pid

      connection = @mq_connection
      reset_connection!
      connection.close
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
