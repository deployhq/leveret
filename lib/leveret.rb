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
  # Raised by {Leveret.confirm_own_publishes!} when RabbitMQ may not have everything this process published.
  PublishNotConfirmed = Class.new(StandardError)

  # Raised when a connection to RabbitMQ does not open within Configuration#connection_start_timeout (see
  # {Leveret.bound_connection_start}). A Worker child usually opens its connection in a job's own +enqueue+; Job#run
  # requeues the job on this error rather than rejecting it. A StandardError, so Bunny's automatic recovery, which
  # retries on any StandardError, treats it as one more failed attempt.
  ConnectionStartTimeout = Class.new(StandardError)

  # Extended onto every Bunny session Leveret creates, so that each start is bounded by {Leveret.bound_connection_start},
  # including the one Bunny's automatic recovery makes (Session#recover_from_network_failure calls #start on the
  # session, which a bound around Leveret's own call to it would not cover).
  module BoundedStart
    def start
      Leveret.bound_connection_start(self) { super }
    end
  end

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
        chan.confirm_select if @confirm_publishes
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
      @connection_recovered = false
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
      return unless @mq_connection && @connection_pid == Process.pid

      connection = @mq_connection
      reset_connection!
      connection.close
    end

    # Run +block+, which opens +session+ (a Bunny::Session), giving up after Configuration#connection_start_timeout
    # with {ConnectionStartTimeout}. Leveret's own sessions reach it through {BoundedStart}; public so that a host
    # application can bound every Bunny session it opens the same way (prepended to Bunny::Session#start). Re-entrant:
    # a start already being bounded on this thread is not bounded twice, so the two together bound a start once.
    #
    # Bunny bounds only parts of a start. Its connection_timeout covers the TCP connect, and its read timeout the AMQP
    # frames, but the TLS handshake between them is a bare OpenSSL::SSL::SSLSocket#connect with no deadline at all,
    # and there are no heartbeats before connection.tune. A broker that accepts the TCP connection and then goes
    # quiet mid-handshake therefore held a Worker child forever: on one production host three children sat in that
    # handshake for three days, and the worker that forked them could not exit until they were killed.
    #
    # The deadline is enforced by closing the session's socket from a watchdog thread, not by Timeout: closing an IO
    # wakes a thread blocked on it with IOError ("stream closed in another thread"), the TLS handshake included, on
    # every Ruby this gem supports, and nothing is raised asynchronously into Bunny's own code. Timeout.timeout would
    # Thread#raise into whatever Bunny is doing, its ensure blocks and its recovery included, and Bunny rescues
    # StandardError inside #start to retry the next host. Whatever Bunny raises instead once its socket is gone, or
    # retries against another host and fails again, is translated into ConnectionStartTimeout once the deadline has
    # passed. The watchdog keeps closing whatever socket the session holds until the block returns, so no retry can
    # outlive it.
    #
    # The watchdog closes the socket rather than the session: Session#close would try the AMQP close handshake on a
    # connection that never opened. Once the deadline has passed, a session whose start was not itself a recovery
    # attempt is also shut down, its own recovery switched off first (#discard_session): its caller never gets it, so
    # nothing else would stop it. Any other failure leaves the session as it is, so a caller that retries #start keeps
    # its automatic recovery. That matters when the start completed just after the deadline, with its reader loop already
    # running against a socket the watchdog has just closed: left alone, recovery would reconnect it in the
    # background, unreferenced. A session that is recovering is left to its recovery, which treats the error as one
    # more failed attempt and tries again.
    def bound_connection_start(session)
      limit = configuration.connection_start_timeout
      return yield if limit.nil? || Thread.current[:leveret_bounding_connection_start]

      # Read before the start, not after: a session whose late start left its reader loop running can begin recovering
      # on its own before the failure is handled, and that must not save it from being discarded.
      recovery_attempt = session.respond_to?(:recovering_from_network_failure?) && session.recovering_from_network_failure?
      state = { done: false, expired: false }
      lock = Mutex.new
      watchdog = Thread.new do
        sleep limit
        loop do
          lock.synchronize do
            break if state[:done]

            state[:expired] = true
            abandon_connection(session)
          end
          break if lock.synchronize { state[:done] }

          sleep 0.1
        end
      end
      Thread.current[:leveret_bounding_connection_start] = true
      begin
        result = yield
      rescue Exception # rubocop:disable Lint/RescueException
        lock.synchronize { state[:done] = true }
        abandon_connection(session)
        if state[:expired]
          discard_session(session) unless recovery_attempt
          raise ConnectionStartTimeout, "RabbitMQ connection did not open within #{limit}s"
        end

        raise
      end
      expired = lock.synchronize { state[:done] = true; state[:expired] }
      if expired # it returned, but only after its socket had been closed under it
        abandon_connection(session)
        discard_session(session) unless recovery_attempt
        raise ConnectionStartTimeout, "RabbitMQ connection did not open within #{limit}s"
      end
      result
    ensure
      Thread.current[:leveret_bounding_connection_start] = nil if watchdog
      watchdog&.kill&.join(1)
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
        conn = Bunny.new(configuration.amqp).extend(BoundedStart)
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

    # Shut down a session whose start ran out of time (see #bound_connection_start, which decides whether to). Recovery
    # is switched off first, so the close cannot itself set off a reconnect. Bounded: the socket is already closed, so
    # the close only stops the session's threads, but nothing here may hang.
    def discard_session(session)
      return unless session.respond_to?(:close)

      session.instance_variable_set(:@automatically_recover, false) if session.instance_variable_defined?(:@automatically_recover)
      # A reader loop that has already begun recovering is not stopped by that flag, and it treats the ShutdownSignal
      # the close sends it as one more recoverable failure, so the close would wait on it for good. With nothing
      # recoverable, the signal ends the recovery and the close completes.
      session.recoverable_exceptions = [] if session.respond_to?(:recoverable_exceptions=)
      Timeout.timeout(5) { session.close }
    rescue Exception # rubocop:disable Lint/RescueException
      nil # discarded either way
    end

    def abandon_connection(conn)
      conn.transport&.close if conn.respond_to?(:transport)
    rescue StandardError
      nil # a socket that will not close is no worse than the failure being raised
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
