require 'spec_helper'

# A Rails app enqueues from every Puma thread, and all of them share Leveret's one channel. The first
# enqueue to a queue declares that queue, the exchange and the binding: synchronous calls whose replies
# arrive in order on the channel. Two threads doing that at once took each other's replies (a thread
# waiting for queue.declare-ok got exchange.declare-ok and raised NoMethodError, undefined method 'queue'),
# right after every restart, when no queue is declared yet.
# A local broker answers in microseconds, which hides the race; a broker across the network does not. This
# stands in for that latency: a thread that has sent a synchronous method waits a little before it collects a
# reply, so another thread's reply can arrive first. Prepended once, active only inside this file's examples.
module BrokerLatency
  class << self
    attr_accessor :enabled
  end

  def wait_on_continuations
    sleep(rand * 0.02) if BrokerLatency.enabled
    super
  end
end
Bunny::Channel.prepend(BrokerLatency)

describe 'Leveret from several threads' do
  ROUNDS = 5
  THREADS = 8

  around do |example|
    BrokerLatency.enabled = true
    example.run
  ensure
    BrokerLatency.enabled = false
  end

  def fresh_job_class
    Class.new do
      include Leveret::Job

      def self.name
        'ThreadSafetyTestJob'
      end
    end
  end

  def queue_names(round)
    Array.new(THREADS) { |i| "thread_safety_#{round}_#{i}" }
  end

  after do
    ROUNDS.times do |round|
      queue_names(round).each do |name|
        channel.queue_delete([Leveret.configuration.queue_name_prefix, name].join('_'))
      rescue Bunny::Exception
        nil
      end
    end
  end

  it 'lets threads enqueue to queues this process has not used yet, at the same time' do
    errors = Queue.new

    ROUNDS.times do |round|
      # A new connection, as a process has after a restart: nothing declared on it yet.
      Leveret.reset_connection!
      job = fresh_job_class
      start = Queue.new
      threads = queue_names(round).map do |name|
        Thread.new do
          start.pop
          job.enqueue(queue_name: name, n: 1)
        rescue StandardError => e
          errors << e
        end
      end
      THREADS.times { start << true }
      # One 10s deadline for the whole round, not 10s per thread.
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
      begin
        threads.each { |t| t.join([deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC), 0].max) }
        stuck = threads.count(&:alive?)
        raise "#{stuck} thread(s) did not finish their enqueue in 10s (round #{round})" if stuck.positive?
      ensure
        # A stuck thread may hold Leveret's lock, and the next round's reset_connection! (or the queue
        # cleanup) would wait on it forever: stop every unfinished thread before going on.
        threads.each { |t| t.kill.join if t.alive? }
      end
    end

    failures = []
    failures << errors.pop until errors.empty?
    expect(failures.map { |e| "#{e.class}: #{e.message}" }).to eq([])

    ROUNDS.times do |round|
      queue_names(round).each do |name|
        expect(get_message_from_queue(name)).to include('job' => 'ThreadSafetyTestJob', 'params' => { 'n' => 1 })
      end
    end
  end
end
