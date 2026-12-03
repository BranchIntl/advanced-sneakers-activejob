# frozen_string_literal: true

require 'logger'
require 'securerandom'

# Closes a shared connection through the management API while a thread publishes.
#
# Many consumer channels and the publisher share a Bunny session, as they do when the publisher
# uses the consumer connection. Bunny reopens the channels one by one, in channel id order, after
# it opens the session. The publisher channel has the highest id, so Bunny reopens it last.
#
# Bunny 3.1 and later mark every channel as closed while they recover the connection. A publish
# on the publisher channel in that window raises Bunny::ChannelAlreadyClosed. The publisher must
# wait until Bunny reopens that channel, and not open a new one: Bunny keeps the old channel and
# reopens it on each later recovery.
#
# Bunny 2.x does not mark the channels as closed. The publish goes out on a channel that the broker
# has not reopened, and the broker closes the connection with "CHANNEL_ERROR - expected
# 'channel.open'". This spec does not run on Bunny 2.x.
describe 'Publisher during a connection recovery', :rabbitmq do
  # A user of its own, so that the spec can close exactly this connection through the HTTP API.
  let(:user) { "connection-recovery-spec-#{SecureRandom.hex(4)}" }
  let(:password) { SecureRandom.hex(8) }
  let(:exchange_name) { 'connection_recovery_spec' }
  let(:queue_name) { 'connection_recovery_spec' }
  let(:consumer_channels) { 20 }
  let(:forced_closes) { 3 }
  let(:bunny_log) { StringIO.new }
  let(:recoveries) { Queue.new }

  let(:session) do
    url = URI(ENV.fetch('RABBITMQ_URL'))
    url.user = user
    url.password = password

    Bunny.new(
      url.to_s,
      network_recovery_interval: 0.2,
      logger: Logger.new(bunny_log, level: :warn)
    )
  end

  let(:admin_connection) { Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start }
  let(:admin_channel) { admin_connection.create_channel }

  let(:publisher) do
    AdvancedSneakersActiveJob::Publisher.new(
      connection: session,
      exchange: exchange_name,
      exchange_options: { type: :direct }
    )
  end

  def wait_until(timeout:, what:)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout

    until yield
      raise "Timed out after #{timeout}s waiting for #{what}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.05
    end
  end

  def drain_queue
    payloads = []

    loop do
      _delivery_info, _properties, payload = admin_channel.basic_get(queue_name, manual_ack: false)
      break if payload.nil?

      payloads << payload
    end

    payloads
  end

  def registered_channels
    session.instance_variable_get(:@channels).size
  end

  before do
    skip 'Bunny 2.x sends a publish on a channel that it has not reopened' if Gem::Version.new(Bunny::VERSION) < Gem::Version.new('3.1')

    rabbitmq_create_user(user, password: password)
    allow(publisher).to receive(:logger).and_return(Logger.new(IO::NULL))

    admin_channel.queue(queue_name, durable: true).bind(admin_channel.direct(exchange_name), routing_key: queue_name)

    session.after_recovery_completed { recoveries << true }
    session.start
    # Named queues: Bunny 3.6 does not recover a consumer of a server-named queue after the
    # second recovery (it consumes from the name of the first recovery, and the broker closes
    # the channel with NOT_FOUND). Kicks workers use named queues.
    consumer_channels.times do |index|
      channel = session.create_channel
      channel.prefetch(1)
      channel.queue("#{queue_name}.consumer.#{index}", exclusive: true).subscribe { |*| nil }
    end
  end

  after do
    session.close if session.open?
    admin_connection.close
    rabbitmq_delete_user(user)
  end

  it 'waits for Bunny to reopen the publisher channel and does not open a new one' do
    stop = false
    errors = Queue.new

    publishing = Thread.new do
      sequence = 0

      until stop
        begin
          publisher.publish("during-#{sequence}", routing_key: queue_name)
        rescue StandardError => e
          errors << e
        end

        sequence += 1
        sleep 0.001
      end
    end

    wait_until(timeout: 10, what: 'the first publish') { publisher.channel }
    channels_before = registered_channels
    publisher_channel = publisher.channel

    forced_closes.times do |index|
      rabbitmq_close_user_connections(user)

      wait_until(timeout: 20, what: "recovery #{index + 1}") { recoveries.size > index }
      sleep 0.3 # let the thread publish on the recovered channel
    end

    stop = true
    publishing.join(30)

    final = Array.new(50) { |index| "final-#{index}" }
    final.each { |payload| publisher.publish(payload, routing_key: queue_name) }

    payloads = []
    wait_until(timeout: 10, what: 'the final messages') do
      payloads.concat(drain_queue)
      (final - payloads).empty?
    end

    aggregate_failures do
      expect(bunny_log.string.scan('Recovering from connection.close').size).to eq(forced_closes)
      expect(bunny_log.string).not_to include("expected 'channel.open'")
      expect(errors.size).to eq(0)
      expect(publisher.channel).to equal(publisher_channel)
      expect(registered_channels).to eq(channels_before)
      expect(payloads.count { |payload| payload.start_with?('during-') }).to be_positive
    end
  end
end
