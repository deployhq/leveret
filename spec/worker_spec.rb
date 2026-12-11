require 'spec_helper'

class DyingTestJob
  include Leveret::Job

  def perform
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

  describe '#fork_and_run' do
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

    def run_in_fork(job_class)
      delivery_info = OpenStruct.new(delivery_tag: 'tag-1', routing_key: 'test', channel: recorder)
      params = Leveret::Parameters.new(job: job_class.name, params: {})
      message = Leveret::Message.new(delivery_info, OpenStruct.new(priority: 1), params)
      worker.send(:fork_and_run, message).join(10)
    end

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

    it 'leaves the message unsettled when the child ends without reporting, and reaps it' do
      thread = run_in_fork(DyingTestJob)
      expect(thread).not_to be_alive
      expect(recorder.calls).to eq([])
    end
  end
end
