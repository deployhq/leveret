module Leveret
  # Subscribes to one or more queues and forks workers to perform jobs as they arrive
  #
  # Call {#do_work} to subscribe to all queues and block the main thread.
  class Worker
    extend Forwardable

    # Wall-clock bound on Configuration#before_child_exit. Generous enough for a log shipper to
    # complete one synchronous HTTP delivery, short enough that an unreachable sink delays a
    # child's exit by seconds rather than pinning a fork slot.
    CHILD_EXIT_HOOK_TIMEOUT = 5

    # Serialises settling deliveries: each child's result is settled from its own thread in the parent, and they all
    # share Leveret.channel.
    SETTLE_LOCK = Mutex.new

    # How long a settle thread waits for its child to exit once the message is settled. The child still has its exit
    # hook to run (bounded by CHILD_EXIT_HOOK_TIMEOUT) and its log to flush; past this the thread stops waiting and
    # leaves the child to its reaper (see #settle_when_reported).
    CHILD_REAP_TIMEOUT = CHILD_EXIT_HOOK_TIMEOUT + 5

    # How long #drain_in_flight waits, after killing the children it gave up on, for their settle threads to notice
    # and requeue their messages. A settle thread checks on its child at least once a second (#read_result).
    KILLED_CHILD_SETTLE_TIMEOUT = 5

    # What the worker knows about one running child: its pid, the delivery tag of its message until that is settled
    # (nil afterwards, while the child finishes exiting), the Process.detach thread that reaps it, and whether
    # #kill_unsettled has begun stopping it.
    InFlight = Struct.new(:pid, :tag, :reaper, :stopping)

    # @!attribute queues
    #   @return [Array<Queue>] All of the queues this worker is going to subscribe to
    # @!attribute consumers
    #   @return [Array<Bunny::Consumer>] All of the actively subscribed queues
    attr_accessor :queues, :consumers

    def_delegators :Leveret, :log, :configuration

    # Create a new worker to process jobs from the list of queue names passed
    #
    # @param [Array<String>] queue_names ([Leveret.configuration.default_queue_name]) A list of queue names for this
    #   worker to subscribe to and process
    def initialize(*queue_names)
      queue_names << configuration.default_queue_name if queue_names.empty?

      self.queues = queue_names.map { |name| Leveret::Queue.new(name) }
      self.consumers = []
      @time_to_die = false
      @stopping = false
      @in_flight = {} # settle thread => InFlight
      @in_flight_lock = Mutex.new
    end

    # Subscribe to all of the {#queues} and begin processing jobs from them. This will block the main
    # thread until an interrupt is received.
    #
    # On interrupt it stops taking new jobs, then waits for every job still running in a child to report and settles
    # it before returning (see #drain_in_flight): only this process can settle those messages, so leaving early would
    # have them redelivered and run again.
    def do_work
      log.info "Starting master process for #{queues.map(&:name).join(', ')}"
      prepare_for_work

      loop do
        if @time_to_die
          stop_starting_jobs
          cancel_subscriptions
          drain_in_flight
          break
        end
        sleep 1
      end
      log.info "Exiting master process"
    end

    private

    # Steps that need to be prepared before we can begin processing jobs
    def prepare_for_work
      setup_traps
      self.process_name = 'leveret-worker-parent'
      start_subscriptions
    end

    # Catch INT and TERM signals and set an instance variable to signal the main loop to quit when possible
    def setup_traps
      trap('INT') do
        @time_to_die = true
      end
      trap('TERM') do
        @time_to_die = true
      end
    end

    # Set the title of this process so it's easier on the eye in top
    def process_name=(name)
      Process.setproctitle(name)
    end

    # Subscribe to each queue defined in {#queues} and add the returned consumer to {#consumers}. This will
    # allow us to gracefully cancel these subscriptions when we need to quit.
    def start_subscriptions
      queues.map do |queue|
        consumers << queue.subscribe do |incoming_message|
          fork_and_run(incoming_message)
        end
      end
    end

    # Send cancel to each consumer in the {#consumers} list. This will end the current subscription.
    def cancel_subscriptions
      log.info "Interrupt received, preparing to exit"
      consumers.each do |consumer|
        log.debug "Cancelling consumer on #{consumer.queue.name}"
        consumer.cancel
      end
    end

    # Fork the current process and run the job described by #payload in the newly created child process. The parent
    # returns to the main loop at once; a thread waits for the child's result and settles the message.
    #
    # The parent settles (acknowledges, rejects or requeues) because a delivery can only be settled on the channel
    # that received it, which is the parent's. A child writing on the parent's connection worked over plain AMQP by
    # luck and breaks it outright over TLS (see Leveret.drop_inherited_connection!). Publishing is the other way round:
    # the child publishes (enqueues, delay republishes) on its own connection, so the parent's consuming connection
    # never publishes and a broker blocking publishers cannot hold up its acknowledgements.
    #
    # Once the worker is stopping, a delivery still arriving (Bunny runs deliveries already queued in its work pool
    # after the consumer is cancelled) is requeued at once instead of started. Forking and registering the child
    # happen under the same lock as that check, so #drain_in_flight never misses a child.
    #
    # @param [Message] payload Message meta and payload to process
    def fork_and_run(incoming_message)
      started = @in_flight_lock.synchronize do
        next if @stopping

        reader, writer = IO.pipe
        begin
          pid = fork { run_child(incoming_message, reader, writer) }
        rescue SystemCallError
          reader.close
          writer.close
          raise
        end

        writer.close
        settle_when_reported(Process.detach(pid), reader, incoming_message)
      end
      return started if started

      log.info "[#{incoming_message.delivery_tag}] Stopping: requeueing #{incoming_message.params[:job]} unstarted"
      SETTLE_LOCK.synchronize { Leveret::ResultHandler.new(incoming_message).handle(:requeue) }
      nil
    end

    # Stop forking new jobs: anything delivered from now on is requeued (see #fork_and_run).
    def stop_starting_jobs
      @in_flight_lock.synchronize { @stopping = true }
    end

    # Everything the child does. Whatever happens, it leaves through exit!, after its exit hook and log flush: never
    # through a normal exit, which would run the at_exit handlers inherited from the parent. A child that fails before
    # reporting is handled by the parent (#settle_unreported).
    def run_child(incoming_message, reader, writer)
      status = 0
      tag = incoming_message.delivery_tag
      begin
        restore_default_signal_handlers
        reader.close
        lead_own_process_group
        self.process_name = 'leveret-worker-child'
        log.info "[#{tag}] Forked to child process #{Process.pid} to run #{incoming_message.params[:job]}"

        Leveret.confirm_publishes!
        Leveret.configuration.after_fork.call

        result = perform_job(incoming_message.params)
        result = publish_and_confirm(result, incoming_message, tag)
        close_own_connection(tag)
        report_result(writer, result, tag)

        log.info "[#{tag}] Exiting child process #{Process.pid}"
      rescue Exception => e # rubocop:disable Lint/RescueException
        status = 1
        log.error "[#{tag}] Child process #{Process.pid} failed: #{e.class}: #{e.message}"
      ensure
        # A TERM or INT here would raise out of the ensure, skip exit! and run the parent's at_exit handlers in this
        # child. What is left is bounded (CHILD_EXIT_HOOK_TIMEOUT, under child_term_grace), and the KILL still follows.
        trap('INT', 'IGNORE')
        trap('TERM', 'IGNORE')
        run_before_child_exit_hook
        flush_own_log
        exit!(status)
      end
    end

    # The child inherits the parent's INT and TERM traps (#setup_traps), which only set a flag nothing in the child
    # reads. Left in place, the TERM #kill_unsettled sends the group would be ignored by the child while it killed
    # the job's git or ssh, and a job reading that as a failure would report :reject and drop its message. With Ruby's
    # own handlers the signal raises SignalException in the job, which no Job#run rescue catches, so the child exits
    # unreported and the message is requeued (#settle_unreported). First thing in the child, before anything can
    # signal its group.
    def restore_default_signal_handlers
      trap('INT', 'DEFAULT')
      trap('TERM', 'DEFAULT')
    end

    # Make this child the leader of its own process group, so that whatever the job starts (git, ssh, a build) can be
    # signalled with it (#kill_unsettled). Otherwise a killed child's subprocesses would keep running alongside the
    # requeued rerun of the same job. Best effort: a child that cannot is still signalled itself.
    def lead_own_process_group
      Process.setpgid(0, 0)
    rescue SystemCallError => e
      log.warn "[#{Process.pid}] Could not give the child its own process group: #{e.class}"
    end

    # Put a delayed job back on the delay queue, then return the result to report once RabbitMQ has confirmed
    # everything the job published (an enqueue, or that republish). If the republish fails or the confirmation cannot
    # be had, the job is requeued rather than acknowledged: running it again is recoverable, losing what it published
    # is not.
    def publish_and_confirm(result, incoming_message, tag)
      Leveret.delay_queue.republish(incoming_message) if result == :delay
      Leveret.confirm_own_publishes!
      result
    rescue StandardError => e
      log.error "[#{tag}] Requeueing: could not publish or confirm what the job published (#{e.class}: #{e.message})"
      :requeue
    end

    # Close the connection this child opened, so it does not end abruptly when the child leaves via exit!. Delivery
    # was settled by #confirm_publishes; this only tidies up, so a failure is logged. Bounded: a broker that does not
    # answer costs the child seconds, never its exit.
    def close_own_connection(tag)
      Timeout.timeout(CHILD_EXIT_HOOK_TIMEOUT) { Leveret.close_own_connection! }
    rescue Exception => e # rubocop:disable Lint/RescueException
      log.warn "[#{tag}] Could not close the child's connection: #{e.class}: #{e.message}"
    end

    # Hand the job's result to the parent as one line. The parent settles the message as soon as it arrives, before
    # this child's exit hook runs, as when the child acknowledged it itself. If the parent has gone (it was killed
    # rather than interrupted), nothing can settle the message any more; say so and carry on to exit.
    def report_result(writer, result, tag)
      writer.puts(result.to_s)
      writer.close
    rescue Errno::EPIPE, IOError => e
      log.warn "[#{tag}] Could not report the result (#{result}) to the parent: #{e.class}"
    end

    # Wait (in a thread, so the main loop keeps consuming) for the child's result, settle the message with it, then
    # wait for the child to exit. Call with @in_flight_lock held: the thread is registered before it can finish.
    #
    # The child is reaped by +reaper+, the Process.detach thread #fork_and_run started for it, and by nothing else:
    # this thread only ever watches it. It used to reap the child itself with a plain Process.wait(pid) in the ensure,
    # and when a worker gave up its drain with a child hung (in an untimed TLS handshake, as it happens), VM teardown
    # killed this thread out of #read_result straight into that wait, where it stayed. The worker sat in teardown for
    # days, unable to exit, while its hung children kept its connection's socket open so RabbitMQ redelivered nothing.
    # Teardown kills a detach thread cleanly. It does not survive one STARTED in an ensure during teardown, which is
    # why the reaper exists from the fork rather than being created here when the wait runs out.
    def settle_when_reported(reaper, reader, incoming_message)
      pid = reaper.pid
      thread = Thread.new do
        begin
          line = read_result(reaper, reader)
          reader.close
          if line && rejected_while_stopping?(line)
            log.warn "[#{incoming_message.delivery_tag}] Child process #{pid} reported reject while being stopped at " \
              "shutdown; treating it as unreported rather than dropping the message"
            settle_unreported(pid, incoming_message)
          elsif line
            SETTLE_LOCK.synchronize { Leveret::ResultHandler.new(incoming_message).handle(line.strip.to_sym) }
            mark_settled
          else
            settle_unreported(pid, incoming_message)
          end
        rescue StandardError => e
          log.error "[#{incoming_message.delivery_tag}] Could not settle the message: #{e.class}: #{e.message}"
        ensure
          await_exit(reaper)
          @in_flight_lock.synchronize { @in_flight.delete(Thread.current) }
        end
      end
      @in_flight[thread] = InFlight.new(pid, incoming_message.delivery_tag, reaper)
      thread
    end

    # A reject reported once #kill_unsettled has signalled the child's group is not trusted: a job whose subprocess was
    # just killed under it may well report failure, but the failure is ours. Other results stand -- a job that finished
    # in the grace period finished.
    def rejected_while_stopping?(line)
      line.strip == 'reject' && @in_flight_lock.synchronize { @in_flight[Thread.current].stopping }
    end

    def mark_settled
      @in_flight_lock.synchronize { @in_flight[Thread.current].tag = nil }
    end

    # Give the child up to CHILD_REAP_TIMEOUT to exit, so the worker keeps counting it (#drain_in_flight) while it
    # finishes its exit hook. Bounded, so nothing can pin this thread; a child that outlives it is still reaped by its
    # reaper whenever it does exit.
    def await_exit(reaper)
      return if reaper.join(CHILD_REAP_TIMEOUT)

      log.warn "Child process #{reaper.pid} is still running #{CHILD_REAP_TIMEOUT}s after its job was settled; " \
        'no longer waiting for it'
    end

    # A child ended without reporting (killed, e.g. by the OOM killer, or failed outside the job). Requeue the message
    # once, so a one-off death neither loses the job nor holds one of the channel's prefetch slots until the worker
    # restarts. If it had already been redelivered, leave it unacknowledged as before: it may kill every child that
    # runs it, and requeueing again would loop. It then holds its slot, and is redelivered, when this worker stops.
    def settle_unreported(pid, incoming_message)
      tag = incoming_message.delivery_tag
      job = incoming_message.params[:job]
      if incoming_message.delivery_info.redelivered
        log.error "[#{tag}] Child process #{pid} ended without reporting a result for #{job}, which had already been " \
          "redelivered; leaving it unacknowledged until this worker stops"
      else
        log.warn "[#{tag}] Child process #{pid} ended without reporting a result for #{job}; requeueing it once"
        SETTLE_LOCK.synchronize { Leveret::ResultHandler.new(incoming_message).handle(:requeue) }
        mark_settled
      end
    end

    # The child's result line, or nil if it exits without one. Watches the child as well as the pipe: a process the
    # job forked (without exec) inherits the pipe's write end and would keep a plain read waiting after the child
    # itself had gone. Reads one line rather than to EOF for the same reason.
    def read_result(reaper, reader)
      buffer = +''
      exited = false
      loop do
        if IO.select([reader], nil, nil, exited ? 0 : 1)
          chunk = reader.read_nonblock(4096, exception: false)
          return nil if chunk.nil? # every writer closed without a full line

          buffer << chunk unless chunk == :wait_readable
          return buffer if buffer.include?("\n")
        elsif exited
          return nil
        elsif !reaper.alive?
          exited = true # check the pipe once more: it may have reported just before exiting
        end
      end
    end

    # Wait for every job still running in a child to report, and settle it, keeping this process and its connection
    # alive meanwhile. With Configuration#shutdown_timeout set, give up after that many seconds.
    #
    # Giving up kills every child whose job is still unsettled, and only those, with everything the child started (see
    # #kill_unsettled): a settled child is merely
    # finishing its exit hook and goes by itself. Leaving them running is not an option. Each holds this process's
    # connection socket, inherited across the fork, so RabbitMQ would see the connection as open and redeliver nothing
    # until they exit, which a child hung on the network never does. Each settle thread then sees its child gone and
    # settles it as one that died unreported (#settle_unreported: requeued once, or left for redelivery), and its reaper
    # reaps it; the drain waits up to KILLED_CHILD_SETTLE_TIMEOUT for that before returning. The kill also lands on
    # a healthy job that simply outlived shutdown_timeout: that was going to be redelivered and run again anyway.
    def drain_in_flight
      deadline = configuration.shutdown_timeout && monotonic_now + configuration.shutdown_timeout
      announced = false
      loop do
        pending = @in_flight_lock.synchronize { @in_flight.transform_values(&:dup) }
        break if pending.empty?

        unless announced
          log.info "Waiting for #{pending.size} running job(s) to finish before exiting"
          announced = true
        end
        remaining = deadline && deadline - monotonic_now
        if remaining && remaining <= 0
          log_left_behind(pending.values)
          kill_unsettled(pending)
          break
        end
        pending.keys.first.join(remaining ? [remaining, 1].min : 1)
      end
    end

    # Name what the drain gave up on: jobs not settled yet (redelivered later) apart from settled ones whose child is
    # only still running its exit hook.
    def log_left_behind(entries)
      unsettled = entries.map(&:tag).compact
      exiting = entries.size - unsettled.size
      unless unsettled.empty?
        log.warn "Exiting with #{unsettled.size} job(s) not settled, to be redelivered: #{unsettled.join(', ')}"
      end
      log.info "Exiting while #{exiting} settled job(s) finish exiting" if exiting.positive?
    end

    # Stop the children of the drain's unsettled jobs, and every process each of them started, then give their settle
    # threads a moment to requeue them (see #drain_in_flight).
    #
    # Each child leads its own process group (#lead_own_process_group), so the group is signalled, not only the
    # child: a job's git or ssh would otherwise outlive it and run alongside the rerun. TERM first, so a job can stop
    # cleanly, then KILL to the whole group once every child has gone or Configuration#child_term_grace has passed.
    # KILL is sent even to a group whose leader has exited, since what it started may not have. Only signals: each
    # child already has its reaper, so no pid is waited on twice. A child whose reaper has already finished is
    # skipped, so a reused pid is never signalled.
    def kill_unsettled(pending)
      unsettled = pending.reject { |_, entry| entry.tag.nil? || !entry.reaper.alive? }
      return if unsettled.empty?

      log.warn "Stopping #{unsettled.size} child process(es) still running unsettled jobs after shutdown_timeout: " +
        unsettled.values.map { |entry| "pid #{entry.pid} [#{entry.tag}]" }.join(', ')
      @in_flight_lock.synchronize do
        unsettled.each_key { |thread| @in_flight[thread].stopping = true if @in_flight[thread] }
      end
      unsettled.each_value { |entry| signal_child_group('TERM', entry) }
      grace_deadline = monotonic_now + (configuration.child_term_grace || 0)
      sleep 0.05 while monotonic_now < grace_deadline && unsettled.values.any? { |entry| entry.reaper.alive? }
      unsettled.each_value { |entry| signal_child_group('KILL', entry) }

      deadline = monotonic_now + KILLED_CHILD_SETTLE_TIMEOUT
      unsettled.each_key { |thread| thread.join([deadline - monotonic_now, 0].max) }
    end

    # Signal the child's process group, or the child alone if it never got a group of its own. The bare pid is
    # signalled only while the child's reaper is still running, so the pid cannot have been reaped and reused. The
    # group is signalled even after the child has gone, for whatever it started: a group id is not reused while any
    # process is still in the group.
    def signal_child_group(signal, entry)
      Process.kill(signal, -entry.pid)
    rescue Errno::ESRCH, Errno::EPERM
      return unless entry.reaper.alive?

      begin
        Process.kill(signal, entry.pid)
      rescue Errno::ESRCH
        nil # gone already
      end
    end

    def monotonic_now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    # Give the host application a chance to flush anything it has buffered before the child
    # leaves via #exit!.
    #
    # #exit! is deliberate -- it skips at_exit handlers that were registered in the PARENT and
    # inherited across the fork, which must not run once per job. But it skips ALL of them, and
    # an in-memory buffer flushed by an at_exit handler goes with them. An HTTP log shipper is
    # the common case: a batching sink relies on `at_exit { close }` to deliver its tail, so the
    # LAST lines a job writes -- the ones saying whether it succeeded -- are the ones most
    # reliably lost. Long jobs hide this, because a periodic flush ships everything except the
    # final batch; short jobs can lose their entire output.
    #
    # Runs after the child has reported its result, which the parent settles as soon as it
    # arrives, so a hook that hangs cannot cause redelivery. Bounded and
    # rescued for the same reason: an unreachable sink must never stop a child exiting, or forks
    # accumulate until the host runs out of processes. A failed flush costs log lines; a wedged
    # child costs the worker.
    def run_before_child_exit_hook
      Timeout.timeout(CHILD_EXIT_HOOK_TIMEOUT) { configuration.before_child_exit.call }
    rescue Exception => e # rubocop:disable Lint/RescueException
      # Timeout::Error is not a StandardError on older rubies, and this runs microseconds before
      # exit! -- there is nothing left to protect by letting anything propagate.
      log.warn "before_child_exit hook failed: #{e.class}: #{e.message}"
    end

    # Flush OUR OWN log before exit! discards it. This gem's log_file defaults to STDOUT, and a
    # redirected STDOUT is block-buffered, so `Exiting child process ...` and anything the job
    # logged -- written in the child, microseconds before exit! -- are usually never written out.
    # (`Job returned ...` is logged by the parent since it settles the message.)
    #
    # This is not theoretical. On one production host over two days the log held 4,769
    # "Forked to child" lines (written by the PARENT, which exits normally and flushes) against
    # 14 "Job returned" lines (written by the CHILD). 0.3%. The result of virtually every job
    # this gem has ever run was discarded by its own exit path, which makes the log useless for
    # the one question it is most often asked: did that job succeed?
    #
    # Must run LAST, so it also flushes whatever before_child_exit logged.
    def flush_own_log
      device = log.instance_variable_get(:@logdev)
      io = device.respond_to?(:dev) ? device.dev : nil
      io.flush if io.respond_to?(:flush)
    rescue Exception # rubocop:disable Lint/RescueException
      # Nothing can be reported here -- reporting is what just failed -- and exit! is next.
    end

    # Constantize the class name in the payload and execute the job with parameters
    #
    # @param [Parameters] payload The job name and parameters the job requires
    # @return [Symbol] :success, :reject or :requeue depending on how job execution went
    def perform_job(payload)
      job_klass = Object.const_get(payload[:job])
      job_klass.perform(Leveret::Parameters.new(payload[:params]))
    end
  end
end
