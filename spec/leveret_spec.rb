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

  describe '.log' do
    let(:log) { Leveret.log }

    it "is a standard ruby log" do
      expect(log).to be_a(Logger)
    end

    it "log level matches the configuration" do
      expect(log.level).to eq(Leveret.configuration.log_level)
    end
  end
end
