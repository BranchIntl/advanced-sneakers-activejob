# frozen_string_literal: true

describe AdvancedSneakersActiveJob::Configuration do
  subject(:configuration) { described_class.new }

  it 'has the documented defaults' do
    expect(configuration).to have_attributes(
      handle_unrouted_messages: true,
      activejob_workers_strategy: :include,
      delayed_queue_prefix: 'delayed',
      delayed_queue_options: { 'x-queue-mode' => 'lazy' },
      log_level: :info,
      delayed_delivery: :legacy,
      delayed_delivery_levels: 20,
      publish_connection: nil,
      publisher_confirms: false,
      publisher_confirm_attempts: 3,
      on_publish_rejected: nil
    )
    expect(configuration.delay_proc.call(Time.now.to_f + 10)).to eq(10)
    expect(configuration.retry_delay_proc.call(3)).to eq(AdvancedSneakersActiveJob::EXPONENTIAL_BACKOFF[3])
  end

  it 'keeps written values per instance' do
    configuration.log_level = :debug

    expect(configuration.config.log_level).to eq(:debug)
    expect(described_class.new.log_level).to eq(:info)
  end

  it 'does not use ActiveSupport::Configurable, which Rails 8.1 deprecates' do
    expect(described_class.ancestors.map(&:name)).not_to include('ActiveSupport::Configurable')
  end
end
