module Leveret
  # Contains everything needed to configure leveret for work. Sensible defaults are included
  # and will be initialized with the class.
  #
  # @!attribute amqp
  #   @return [String] Location of your RabbitMQ server. Default: +"amqp://guest:guest@localhost:5672/"+
  # @!attribute exchange_name
  #   @return [String] Name of the exchange for Leveret to publish messages to. Default: +"leveret_exch"+
  # @!attribute queue_name_prefix
  #   @return [String] This value will be prefixed to all queues created on your RabbitMQ instance.
  #     Default: +"leveret_queue"+
  # @!attribute delay_exchange_name
  #   @return [String] Name of the exchange for Leveret to publish to that should be processed later.
  #     Default: +"leveret_delay_exch"+
  # @!attribute delay_queue_name
  #   @return [String] Name of the queue for Leveret to use to store messages that should be processed later.
  #     Default: +"leveret_delay_queue"+
  # @!attribute delay_time
  #   @return [Integer] Amount of time a delayed message should say on the delay queue in milliseconds Default: +10000+
  # @!attribute delay_exchange_name
  #   @return [String] Name of the exchange for Leveret to publish messages to. Default: +"leveret_exch"+
  # @!attribute log_file
  #   @return [String] The path where logfiles should be written to. Default: +STDOUT+
  # @!attribute log_level
  #   @return [Integer] The log severity which should be output to the log. Default: +Logger::DEBUG+
  # @!attribute default_queue_name
  #   @return [String] The name of the queue that will be use unless explicitly specified in a job. Default:
  #     +"standard"+
  # @!attribute after_fork
  #   @return [Proc] A proc which will be executed in a child after forking to process a message. Default: +proc {}+
  # @!attribute error_handler
  #   @return [Proc] A proc which will be called if a job raises an exception. Default: +proc {|ex| ex }+
  # @!attribute before_child_exit
  #   @return [Proc] A proc executed in the child immediately before it exits, after it has reported its result
  #     to the parent (which settles the message). The child leaves via +Kernel#exit!+, which skips +at_exit+ and
  #     every buffer with it, so any sink that batches in memory (an HTTP log shipper, a metrics client) silently
  #     loses whatever the job wrote last. Use this hook to flush those. Bounded by
  #     {Worker::CHILD_EXIT_HOOK_TIMEOUT} and rescued, so a slow sink cannot stop a child exiting.
  #     Default: +proc {}+
  # @!attribute concurrent_fork_count
  #   @return [Integer] The number of jobs that can be processes simultanously. Default: +1+
  # @!attribute shutdown_timeout
  #   @return [Numeric, nil] On interrupt, how many seconds the worker waits for jobs still running in its children
  #     to finish before it exits. Only the worker can settle those messages, so any left when it gives up are
  #     redelivered and run again. Default: +nil+, wait for every one of them however long it takes.
  #     When it does expire, children whose jobs are still unsettled are stopped, with every process they started:
  #     TERM, then KILL after {#child_term_grace} (see Worker#kill_unsettled).
  # @!attribute child_term_grace
  #   @return [Numeric] Seconds between the TERM and the KILL sent to an unsettled child's process group when
  #     shutdown_timeout expires. Default: +10+.
  # @!attribute connection_start_timeout
  #   @return [Numeric, nil] Seconds a new RabbitMQ connection may take to open (TCP connect, TLS handshake and AMQP
  #     handshake together) before {Leveret::ConnectionStartTimeout} is raised. Bunny leaves the TLS handshake
  #     unbounded, so without this a broker that stops answering mid-handshake holds the process forever.
  #     Default: +30+. +nil+ leaves it unbounded.
  class Configuration
    attr_accessor :amqp, :exchange_name, :queue_name_prefix, :log_file, :log_level, :default_queue_name, :after_fork,
      :error_handler, :concurrent_fork_count, :delay_exchange_name, :delay_queue_name, :delay_time,
      :before_child_exit, :shutdown_timeout, :connection_start_timeout, :child_term_grace

    # Create a new instance of Configuration with a set of sane defaults.
    def initialize
      assign_defaults
    end

    private

    def assign_defaults
      self.amqp = "amqp://guest:guest@localhost:5672"
      self.exchange_name = 'leveret_exch'
      self.log_file = STDOUT
      self.log_level = Logger::DEBUG
      self.queue_name_prefix = 'leveret_queue'
      self.default_queue_name = 'standard'
      self.delay_exchange_name = 'leveret_delay_exch'
      self.delay_queue_name = 'leveret_delay_queue'
      self.delay_time = 10_000
      self.after_fork = proc {}
      self.before_child_exit = proc {}
      self.error_handler = proc { |ex| ex }
      self.concurrent_fork_count = 1
      self.shutdown_timeout = nil
      self.connection_start_timeout = 30
      self.child_term_grace = 10
    end
  end
end
