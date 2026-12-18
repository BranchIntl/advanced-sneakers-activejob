# frozen_string_literal: true

require 'logger'
require 'timeout'

# The broker closes the publish channel here. These examples run on Bunny 2.24 and on Bunny 3.x, which
# give the reason in different places.
describe 'config.on_publish_rejected', :rabbitmq do
  let(:calls) { Queue.new }
  # A rejected message gets no confirm, so each confirm wait ends at the continuation timeout.
  let(:connection) do
    Bunny.new(ENV.fetch('RABBITMQ_URL'), continuation_timeout: 1_000, logger: Logger.new(IO::NULL)).start
  end
  let(:admin_connection) { Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start }
  let(:admin_channel) { admin_connection.create_channel }
  let(:queue) { admin_channel.queue('custom', durable: true) }
  let(:publisher) do
    AdvancedSneakersActiveJob::Publisher.new(
      connection: connection,
      exchange: 'activejob',
      exchange_options: { type: :direct, durable: true },
      publisher_confirms: publisher_confirms
    )
  end

  # The default max_message_size is 16 MiB on RabbitMQ 4.x and 128 MiB on 3.13.
  let(:max_message_size) { admin_connection.server_properties['version'].to_i >= 4 ? 16 * 1024 * 1024 : 128 * 1024 * 1024 }

  around do |example|
    config = AdvancedSneakersActiveJob.config
    previous = config.on_publish_rejected
    config.on_publish_rejected = ->(**rejection) { calls << rejection }
    example.run
  ensure
    config.on_publish_rejected = previous
  end

  before do
    allow(publisher).to receive(:logger).and_return(Logger.new(IO::NULL))
    queue.bind(admin_channel.direct('activejob', durable: true), routing_key: 'custom')
  end

  after do
    connection.close
    admin_connection.close
  end

  def job_message(job_class, argument)
    ActiveSupport::JSON.encode('job_class' => job_class, 'job_id' => '1', 'queue_name' => 'custom', 'arguments' => [argument])
  end

  def publish(message)
    publisher.publish(message, routing_key: 'custom')
  end

  def next_call
    Timeout.timeout(10) { calls.pop }
  end

  def wait_for_closed_channel
    Timeout.timeout(10) { sleep 0.01 while publisher.channel.open? }
    sleep 0.1 # Bunny stores the reason after it marks the channel as closed
  end

  def expect_next_message_delivered
    Timeout.timeout(10) { sleep 0.01 until queue.message_count == 1 }
    expect(queue.pop.last).to include('NextJob')
  end

  shared_examples 'a reason other than the message size' do
    it 'gives the reason without a job, and publishes the next message' do
      publish(job_message('FirstJob', 'a'))
      Timeout.timeout(10) { sleep 0.01 until queue.message_count == 1 }
      queue.purge

      publisher.channel.basic_publish('x', 'missing_exchange', 'custom')
      wait_for_closed_channel
      publish(job_message('NextJob', 'a'))

      expect(next_call).to match(
        reason: a_string_starting_with("NOT_FOUND - no exchange 'missing_exchange'"), reply_code: 404, job_class: nil, queue_name: nil
      )
      expect(calls).to be_empty
      expect_next_message_delivered
    end
  end

  context 'with publisher confirms off' do
    let(:publisher_confirms) { false }

    it_behaves_like 'a reason other than the message size'

    it 'names the job that is over the size limit, and publishes the next message' do
      publish(job_message('LargeJob', 'a' * max_message_size))
      wait_for_closed_channel
      publish(job_message('NextJob', 'a'))

      expect(next_call).to match(
        reason: a_string_matching(/\APRECONDITION_FAILED - message size \d+ is larger than/),
        reply_code: 406, job_class: 'LargeJob', queue_name: 'custom'
      )
      expect(calls).to be_empty
      expect_next_message_delivered
    end
  end

  context 'with publisher confirms on' do
    let(:publisher_confirms) { true }

    it_behaves_like 'a reason other than the message size'

    it 'names the job for each attempt that the broker rejects, and publishes the next message' do
      expect { publish(job_message('LargeJob', 'a' * max_message_size)) }
        .to raise_error(AdvancedSneakersActiveJob::PublishNotConfirmed)
      publish(job_message('NextJob', 'a'))

      rejections = Array.new(AdvancedSneakersActiveJob.config.publisher_confirm_attempts) { next_call }
      expect(rejections).to all(include(reply_code: 406, job_class: 'LargeJob', queue_name: 'custom'))
      expect(calls).to be_empty
      expect_next_message_delivered
    end
  end
end
