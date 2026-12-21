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
