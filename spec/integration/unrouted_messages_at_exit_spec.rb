# frozen_string_literal: true

describe 'Unrouted messages at process exit', :rabbitmq do
  before { cleanup_logs }

  it 'creates the delayed queue of a job that is published right before the process exits' do
    delays = (61..65).to_a

    delays.each do |delay|
      in_app_process(adapter: :advanced_sneakers, env: { 'DELAY' => delay.to_s }) do
        CustomQueueJob.set(wait: ENV['DELAY'].to_i.seconds).perform_later('published right before exit')
        # A busy thread holds the GVL, like other work of a loaded process, so the basic.return
        # gets to the publisher later than the process starts to exit.
        Thread.new { loop { nil } }
        nil
      end
    end

    missing_queues = delays.map { |delay| "delayed:#{delay}" } - rabbitmq_queues(columns: [:name]).map { |queue| queue['name'] }

    expect(missing_queues).to be_empty
  end
end
