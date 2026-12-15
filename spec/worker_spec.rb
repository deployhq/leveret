require 'spec_helper'

class DyingTestJob
  include Leveret::Job

  def perform
    exit!(1)
  end
end

class SlowTestJob
  include Leveret::Job

  def perform
    sleep(params[:seconds] || 0.5)
  end
end

class DelayTestJob
  include Leveret::Job

  def perform
    raise DelayJob
  end
end

# Forks a process that holds the result pipe open (a fork without exec inherits it), then dies without reporting.
class OrphaningTestJob
  include Leveret::Job

  def perform
    fork do
      sleep 3
      exit!(0)
    end
    exit!(1)
  end
end

describe Leveret::Worker do
  describe '.new' do
    it 'uses the default queue if none is specified' do
      worker = Leveret::Worker.new
      expect(worker.queues.map(&:name)).to eq([Leveret.configuration.default_queue_name])
    end

    it 'can use custom queue names' do
      queue_names = %w[test other]

      worker = Leveret::Worker.new(*queue_names)
      expect(worker.queues.map(&:name)).to eq(queue_names)
    end
  end

  # The child leaves via exit!, which skips at_exit and every buffer flushed by one. This hook is
  # the only opportunity a batching sink gets to deliver what the job just wrote.
  describe '#run_before_child_exit_hook' do
    subject(:worker) { Leveret::Worker.new }

    def run_hook
      worker.send(:run_before_child_exit_hook)
    end

    around do |example|
      original = Leveret.configuration.before_child_exit
      example.run
      Leveret.configuration.before_child_exit = original
    end

    it 'calls the configured hook' do
      called = false
      Leveret.configuration.before_child_exit = proc { called = true }

      run_hook

      expect(called).to be(true)
    end

    it 'is a no-op with the default hook' do
      expect { run_hook }.not_to raise_error
    end

    it 'swallows an exception raised by the hook' do
      Leveret.configuration.before_child_exit = proc { raise 'sink unavailable' }

      expect { run_hook }.not_to raise_error
    end

    # Timeout::Error does not descend from StandardError on the rubies this gem supports, so a
    # bare `rescue StandardError` would let it escape and stop the child exiting.
    it 'swallows a non-StandardError raised by the hook' do
      Leveret.configuration.before_child_exit = proc { raise Timeout::Error, 'too slow' }

      expect { run_hook }.not_to raise_error
    end

    it 'still flushes our own log when the hook itself blows up' do
      Leveret.configuration.before_child_exit = proc { raise 'sink unavailable' }

      expect do
        run_hook
        worker.send(:flush_own_log)
      end.not_to raise_error
    end

    it 'gives up on a hanging hook instead of blocking the exit forever' do
      stub_const("#{described_class}::CHILD_EXIT_HOOK_TIMEOUT", 0.1)
      Leveret.configuration.before_child_exit = proc { sleep 5 }

      started = Time.now
      expect { run_hook }.not_to raise_error

      expect(Time.now - started).to be < 2
    end
  end

  # The child writes "Exiting child process ..." (and whatever the job logged) microseconds before
  # exit!, and a redirected STDOUT is block-buffered, so without this it is usually lost.
  describe '#flush_own_log' do
    # Built BEFORE the logger is stubbed: Worker.new logs while connecting to its queues, so a
    # stub installed first would be exercised by construction rather than by the method itself.
    let!(:worker) { Leveret::Worker.new }

    it "flushes the logger's underlying IO" do
      io = StringIO.new
      allow(Leveret).to receive(:log).and_return(Logger.new(io))
      expect(io).to receive(:flush).at_least(:once)

      worker.send(:flush_own_log)
    end

    it 'does not raise when the logger exposes no flushable device' do
      allow(Leveret).to receive(:log).and_return(double('logger'))

      expect { worker.send(:flush_own_log) }.not_to raise_error
    end

    it 'does not raise when flushing itself fails' do
      io = StringIO.new
      allow(io).to receive(:flush).and_raise(IOError, 'stream closed')
      allow(Leveret).to receive(:log).and_return(Logger.new(io))

      expect { worker.send(:flush_own_log) }.not_to raise_error
    end
  end

  describe 'settling messages from forked children' do
    # Stands in for the delivery's channel. A call made in a forked child lands in the child's copy of this object,
    # so the parent only ever sees the calls it made itself.
    let(:recorder) do
      Class.new do
        attr_reader :calls

        def initialize
          @calls = []
        end

        def acknowledge(tag, *)
          @calls << [:acknowledge, tag, Process.pid]
        end

        def reject(tag, requeue = false)
          @calls << [requeue ? :requeue : :reject, tag, Process.pid]
        end
      end.new
    end
    let(:worker) { Leveret::Worker.new('test') }

    def message_for(job_name, tag: 'tag-1', params: {}, redelivered: false)
      delivery_info = OpenStruct.new(delivery_tag: tag, routing_key: 'test', channel: recorder, redelivered: redelivered)
      Leveret::Message.new(delivery_info, OpenStruct.new(priority: 1),
        Leveret::Parameters.new(job: job_name, params: params))
    end

    def start_in_fork(job_class, **opts)
      worker.send(:fork_and_run, message_for(job_class.name, **opts))
    end

    def run_in_fork(job_class, **opts)
      start_in_fork(job_class, **opts).join(10)
    end

    describe '#fork_and_run' do
      it 'acknowledges a successful job from the parent process' do
        run_in_fork(TestJob)
        expect(recorder.calls).to eq([[:acknowledge, 'tag-1', Process.pid]])
      end

      it 'rejects a rejected job from the parent process' do
        run_in_fork(RejectTestJob)
        expect(recorder.calls).to eq([[:reject, 'tag-1', Process.pid]])
      end

      it 'requeues a requeued job from the parent process' do
        run_in_fork(RequeueTestJob)
        expect(recorder.calls).to eq([[:requeue, 'tag-1', Process.pid]])
      end

      it 'settles children running at the same time each exactly once' do
        threads = %w[tag-1 tag-2 tag-3].map { |tag| start_in_fork(SlowTestJob, tag: tag, params: { seconds: 0.3 }) }
        threads.each { |t| t.join(10) }
        expect(recorder.calls.sort).to eq(%w[tag-1 tag-2 tag-3].map { |tag| [:acknowledge, tag, Process.pid] })
      end

      it 'acknowledges a delayed job, whose child has already put it on the delay queue' do
        name = Leveret.configuration.delay_queue_name
        Leveret.delay_queue # declares the delay queue
        before = Leveret.channel.queue_declare(name, passive: true).message_count

        run_in_fork(DelayTestJob)

        expect(recorder.calls).to eq([[:acknowledge, 'tag-1', Process.pid]])
        expect(Leveret.channel.queue_declare(name, passive: true).message_count).to eq(before + 1)
      ensure
        # Otherwise it expires into the test queue seconds later, under another example.
        Leveret.channel.queue_purge(name)
      end

      it 'requeues the message once when the child ends without reporting, and reaps it' do
        thread = run_in_fork(DyingTestJob)
        expect(thread).not_to be_alive
        expect(recorder.calls).to eq([[:requeue, 'tag-1', Process.pid]])
      end

      it 'leaves a redelivered message unsettled when its child ends without reporting again' do
        thread = run_in_fork(DyingTestJob, redelivered: true)
        expect(thread).not_to be_alive
        expect(recorder.calls).to eq([])
      end

      it 'requeues the message once when the child fails outside the job' do
        thread = worker.send(:fork_and_run, message_for('NoSuchTestJob')).join(10)
        expect(thread).not_to be_alive
        expect(recorder.calls).to eq([[:requeue, 'tag-1', Process.pid]])
      end

      it 'notices the child has gone even while a process it forked keeps the pipe open' do
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        thread = run_in_fork(OrphaningTestJob)

        expect(thread).not_to be_alive
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 2.5
        expect(recorder.calls).to eq([[:requeue, 'tag-1', Process.pid]])
      end

      it 'requeues the job instead of acknowledging it when what it published cannot be confirmed' do
        allow(Leveret).to receive(:confirm_own_publishes!).and_raise(Leveret::PublishNotConfirmed, 'lost') # inherited
        run_in_fork(TestJob)
        expect(recorder.calls).to eq([[:requeue, 'tag-1', Process.pid]])
      end

      it 'requeues a delayed job whose republish fails, instead of leaving it unsettled' do
        allow_any_instance_of(Leveret::DelayQueue).to receive(:republish).and_raise(IOError, 'closed') # inherited
        run_in_fork(DelayTestJob)
        expect(recorder.calls).to eq([[:requeue, 'tag-1', Process.pid]])
      end

      it 'requeues a delivery that arrives once the worker is stopping, without starting it' do
        worker.send(:stop_starting_jobs)
        expect(worker).not_to receive(:fork)

        expect(start_in_fork(TestJob)).to be_nil
        expect(recorder.calls).to eq([[:requeue, 'tag-1', Process.pid]])
      end

      it 'closes both ends of the pipe when the fork fails' do
        pipe = nil
        allow(IO).to receive(:pipe).and_wrap_original { |original| pipe = original.call }
        allow(worker).to receive(:fork).and_raise(Errno::EAGAIN)

        expect { worker.send(:fork_and_run, message_for('TestJob')) }.to raise_error(Errno::EAGAIN)
        expect(pipe).to all(be_closed)
      end
    end

    describe '#drain_in_flight' do
      around do |example|
        original = Leveret.configuration.shutdown_timeout
        example.run
      ensure
        Leveret.configuration.shutdown_timeout = original
      end

      it 'waits for a running job to finish and settles it before returning' do
        thread = start_in_fork(SlowTestJob, params: { seconds: 0.5 })
        worker.send(:drain_in_flight)

        expect(thread).not_to be_alive
        expect(recorder.calls).to eq([[:acknowledge, 'tag-1', Process.pid]])
      end

      it 'gives up after shutdown_timeout, leaving the job unsettled' do
        Leveret.configuration.shutdown_timeout = 0.2
        thread = start_in_fork(SlowTestJob, params: { seconds: 2 })

        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        worker.send(:drain_in_flight)

        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1.5
        expect(recorder.calls).to eq([])
      ensure
        thread&.join(10)
      end

      it 'does not report a job as unsettled when only its exit hook is still running' do
        original_hook = Leveret.configuration.before_child_exit
        Leveret.configuration.before_child_exit = proc { sleep 1 }
        Leveret.configuration.shutdown_timeout = 0.5
        io = StringIO.new
        allow(Leveret).to receive(:log).and_return(Logger.new(io))

        thread = start_in_fork(TestJob)
        worker.send(:drain_in_flight)

        expect(recorder.calls).to eq([[:acknowledge, 'tag-1', Process.pid]])
        expect(io.string).not_to include('not settled')
        expect(io.string).to include('1 settled job(s) finish exiting')
      ensure
        thread&.join(10)
        Leveret.configuration.before_child_exit = original_hook
      end
    end

    describe '#report_result' do
      it 'does not raise when the parent has gone' do
        reader, writer = IO.pipe
        reader.close

        expect { worker.send(:report_result, writer, :success, 'tag-1') }.not_to raise_error
      end
    end
  end
end
