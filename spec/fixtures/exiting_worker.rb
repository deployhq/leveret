# Run by worker_spec as its own Ruby process, so that what is tested is the whole process exit, VM teardown included,
# which a forked RSpec process would not exercise cleanly. Starts one job whose child hangs, prints the child's pid,
# optionally drains (with a short shutdown_timeout), then lets the main thread end as do_work would.
#
#   ruby -Ilib spec/fixtures/exiting_worker.rb [drain|no-drain]
require 'leveret'
require 'ostruct'

class HangingFixtureJob
  include Leveret::Job

  def perform
    sleep 60
  end
end

# Reports each child's pid, so the spec can check on it and clean up.
Leveret::Worker.prepend(Module.new do
  private

  def fork(*)
    pid = super
    $stdout.puts(pid)
    $stdout.flush
    pid
  end
end)

Leveret.configure do |config|
  config.amqp = ENV.fetch('LEVERET_AMQP_URL', 'amqp://guest:guest@localhost:5672')
  config.log_level = Logger::FATAL
  config.shutdown_timeout = 0.2
end

channel = Class.new do
  def acknowledge(*); end

  def reject(*); end
end.new
delivery_info = OpenStruct.new(delivery_tag: 'fixture', routing_key: 'test', channel: channel, redelivered: false)
message = Leveret::Message.new(delivery_info, OpenStruct.new(priority: 1),
  Leveret::Parameters.new(job: 'HangingFixtureJob', params: {}))

worker = Leveret::Worker.new('test')
worker.send(:fork_and_run, message)
sleep 0.3
worker.send(:drain_in_flight) if ARGV.first == 'drain'
