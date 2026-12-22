require 'spec_helper'

describe Leveret do
  it 'has a version number' do
    expect(Leveret::VERSION).not_to be nil
  end

  describe '.configuration' do
    it { expect(Leveret.configuration).to be_a(Leveret::Configuration) }
  end

  describe '.configure' do
    # Restores the broker address afterwards: anything that connects later in the run (a forked child does) would
    # otherwise get the test address.
    around do |example|
      original = Leveret.configuration.amqp
      example.run
    ensure
      Leveret.configuration.amqp = original
    end

    it 'can be configured using a block' do
      amqp = "ampq://test-address/"

      Leveret.configure do |config|
        config.amqp = amqp
      end

      expect(Leveret.configuration.amqp).to eq(amqp)
    end
  end

  describe '.channel' do
    let(:channel) { Leveret.channel }

    it "must be a bunny channel" do
      expect(channel).to be_a(Bunny::Channel)
    end

    it 'must prefetch only 1 message at a time' do
      expect(channel.prefetch_count).to eq(Leveret.configuration.concurrent_fork_count)
    end
  end

  describe '.exchange' do
    let(:exchange) { Leveret.exchange }

    it 'must be a bunny exchange' do
      expect(exchange).to be_a(Bunny::Exchange)
    end

    it 'must be named according to the configuration' do
      expect(exchange.name).to eq(Leveret.configuration.exchange_name)
    end

    it 'must survive a rabbitmq restart' do
      expect(exchange.durable?).to be true
    end

    it 'must survive all consumers disconnecting' do
      expect(exchange.auto_delete?).to be false
    end
  end

  describe 'after a fork' do
    it "gives the child its own channel and exchange and leaves the parent's connection open" do
      parent_channel = Leveret.channel
      parent_exchange = Leveret.exchange
      reader, writer = IO.pipe
      pid = fork do
        reader.close
        child_channel = Leveret.channel
        own = !child_channel.equal?(parent_channel) &&
              !child_channel.connection.equal?(parent_channel.connection) &&
              !Leveret.exchange.equal?(parent_exchange) &&
              Leveret.exchange.channel.equal?(child_channel)
        writer.puts(own ? 'own' : 'inherited')
        writer.close
        exit!(0)
      end
      writer.close
      reported = reader.gets.to_s.strip
      Process.wait(pid)

      expect(reported).to eq('own')
      expect(parent_channel).to be_open
      expect(Leveret.channel).to equal(parent_channel)
    end
  end

  describe '.confirm_own_publishes!' do
    # Runs in a fork, as in a Worker child, so the parent's connection is not touched. Returns what the child saw.
    def in_child(recover:)
      reader, writer = IO.pipe
      pid = fork do
        reader.close
        Leveret.confirm_publishes!
        Leveret.exchange.publish('{}', routing_key: 'no-such-queue')
        if recover
          # The publish is confirmed first: a recovery afterwards must still count, because a publish made while it
          # starts may never be tracked at all.
          Leveret.channel.wait_for_confirms
          Leveret.send(:mq_connection).notify_of_recovery_attempt_start
        end
        outcome = begin
          Leveret.confirm_own_publishes!
          'confirmed'
        rescue Leveret::PublishNotConfirmed
          'not confirmed'
        end
        writer.puts(outcome)
        writer.close
        exit!(0)
      end
      writer.close
      reader.gets.to_s.strip
    ensure
      Process.wait(pid) if pid
    end

    it 'returns once the broker has confirmed what this process published' do
      expect(in_child(recover: false)).to eq('confirmed')
    end

    it 'refuses to vouch for anything once the connection has started a recovery' do
      expect(in_child(recover: true)).to eq('not confirmed')
    end
  end

  describe '.log' do
    let(:log) { Leveret.log }

    it "is a standard ruby log" do
      expect(log).to be_a(Logger)
    end

    it "log level matches the configuration" do
      expect(log.level).to eq(Leveret.configuration.log_level)
    end
  end

  describe '.bound_connection_start' do
    let(:session) { Bunny.new(Leveret.configuration.amqp) } # never started here

    it 'returns what the block returns, leaving no watchdog behind' do
      before = Thread.list.size
      expect(Leveret.bound_connection_start(session) { :opened }).to eq(:opened)
      expect(Thread.list.size).to eq(before)
    end

    # Bunny retries #start recursively, and a host application may bound Session#start as well as Leveret
    # bounding its own call to it.
    it 'bounds a nested start once' do
      watchdogs = 0
      allow(Thread).to receive(:new).and_wrap_original { |original, *args, &blk| watchdogs += 1; original.call(*args, &blk) }

      Leveret.bound_connection_start(session) { Leveret.bound_connection_start(session) { :opened } }

      expect(watchdogs).to eq(1)
    end

    it 'passes through a failure that is not the deadline' do
      expect { Leveret.bound_connection_start(session) { raise IOError, 'refused' } }.to raise_error(IOError, 'refused')
    end
  end

  # Runs the block in a fork, so nothing it connects or configures reaches this process; returns what it returned, as
  # a string, or the class of what it raised.
  def outcome_in_child
    reader, writer = IO.pipe
    pid = fork do
      reader.close
      outcome = begin
        yield.to_s
      rescue Exception => e # rubocop:disable Lint/RescueException
        e.class.name
      end
      writer.puts(outcome)
      writer.close
      exit!(0)
    end
    writer.close
    Timeout.timeout(20) { reader.gets.to_s.strip }
  ensure
    reader&.close
    if pid
      begin
        Process.kill('KILL', pid)
      rescue Errno::ESRCH
        nil
      end
      Process.wait(pid)
    end
  end

  describe 'automatic recovery' do
    # Bunny's recovery calls #start on the session itself, outside any bound around Leveret's own call, so each session
    # Leveret creates carries the bound with it. The private method that does it was renamed in Bunny 3.
    def recover(session)
      recovery = %i[recover_connection_and_channels recover_from_network_failure].find { |m| session.respond_to?(m, true) }
      session.send(recovery)
    end

    it "bounds the reconnects of the sessions Leveret creates" do
      with_silent_server do |port, _accepted|
        created = outcome_in_child do
          session = nil
          allow(Bunny).to receive(:new).and_wrap_original { |original, *args| session = original.call(*args) }
          Leveret.confirm_publishes!
          Leveret.configuration.amqp = silent_tls_amqp(port)
          Leveret.configuration.connection_start_timeout = 0.3
          begin
            Leveret.channel
          rescue Leveret::ConnectionStartTimeout
            nil
          end
          session.is_a?(Leveret::BoundedStart)
        end
        expect(created).to eq('true')

        recovered = outcome_in_child do
          Leveret.configuration.connection_start_timeout = 0.3
          session = Bunny.new(silent_tls_amqp(port).merge(network_recovery_interval: 0)).extend(Leveret::BoundedStart)
          session.recoverable_exceptions = [] # end recovery at the first failed attempt
          recover(session)
        end
        expect(recovered).to eq('Leveret::ConnectionStartTimeout')
      end
    end
  end

  describe 'a session whose start failed' do
    # Runs a bounded "start" on a real, open session in a child: +start+ is the block's body, and the deadline is 0.2s.
    # Returns whether the session was closed and whether it still recovers automatically, plus what was raised.
    def after_failed_start(recovering_before: false, &start)
      outcome_in_child do
        Leveret.configuration.connection_start_timeout = 0.2
        session = Bunny.new(Leveret.configuration.amqp, automatically_recover: true)
        session.start
        allow(session).to receive(:recovering_from_network_failure?).and_return(recovering_before)
        raised = begin
          Leveret.bound_connection_start(session) { start.call(session) }
          'none'
        rescue StandardError => e
          e.class.name
        end
        [session.closed?, session.automatically_recover?, raised].join(' ')
      end
    end

    # A start that completed just after the deadline has a reader loop running against a closed socket; left alone,
    # its recovery would reconnect it in the background with nothing holding it.
    it 'is closed, with its recovery switched off, when it ran out of time' do
      expect(after_failed_start { sleep 0.5 }).to eq('true false Leveret::ConnectionStartTimeout')
    end

    # The reader loop of a late start can begin recovering before the failure is handled. That recovery is not the
    # start this call made, so it must not keep the session alive.
    it 'is discarded even when it began recovering during the start' do
      outcome = after_failed_start do |session|
        allow(session).to receive(:recovering_from_network_failure?).and_return(true)
        sleep 0.5
      end
      expect(outcome).to eq('true false Leveret::ConnectionStartTimeout')
    end

    it 'is left to its recovery when the start was a recovery attempt' do
      expect(after_failed_start(recovering_before: true) { sleep 0.5 }).to eq('false true Leveret::ConnectionStartTimeout')
    end

    # A host application that retries #start after an ordinary failure keeps its automatic recovery.
    it 'is left alone when it failed for any other reason' do
      expect(after_failed_start { raise IOError, 'refused' }).to eq('false true IOError')
    end
  end

  describe 'opening a connection' do
    # Bunny leaves the TLS handshake untimed. A broker that accepted the TCP connection and then went quiet held
    # production Worker children in it for days.
    it 'gives up on a TLS handshake that never completes, closing the socket and keeping no connection' do
      with_silent_server do |port, accepted|
        reader, writer = IO.pipe
        pid = fork do
          reader.close
          Leveret.confirm_publishes! # as a Worker child does: forget the parent's connection
          Leveret.configuration.amqp = silent_tls_amqp(port)
          Leveret.configuration.connection_start_timeout = 0.5
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          outcome = begin
            Leveret.channel
            'connected'
          rescue Leveret::ConnectionStartTimeout => e
            elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
            kept = Leveret.instance_variable_get(:@mq_connection) ? 'kept' : 'none'
            "#{e.class} #{elapsed.round(1)} #{kept}"
          end
          writer.puts(outcome)
          writer.close
          sleep 3 # still alive while the parent checks the socket, so only an explicit close can explain EOF
          exit!(0)
        end
        writer.close

        error, elapsed, kept = reader.gets.to_s.split
        expect(error).to eq('Leveret::ConnectionStartTimeout')
        expect(elapsed.to_f).to be_between(0.4, 3)
        expect(kept).to eq('none')
        expect(closed_by_peer?(accepted.pop, 1)).to be(true)
      ensure
        if pid
          Process.kill('KILL', pid)
          Process.wait(pid)
        end
      end
    end
  end
end
