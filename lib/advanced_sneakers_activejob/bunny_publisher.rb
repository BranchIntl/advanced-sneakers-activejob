# frozen_string_literal: true

require 'timeout'

require 'active_support'
require 'active_support/core_ext'
require 'bunny'

# Publisher base classes, vendored from bunny-publisher 0.2.0
# (https://github.com/veeqo/bunny-publisher), Copyright (c) 2020 Rustam Sharshenov,
# under the MIT licence in bunny_publisher/LICENSE.txt.
#
# bunny-publisher 0.2.0 is the last release (2020) and requires bunny ~> 2.17. A copy in this
# gem lets an application use Bunny 3.x. Only Base, Callbacks, Mandatory and the errors are
# copied; the module-level BunnyPublisher.publish/.configure and BunnyPublisher::Test are not
# used by this gem. The namespace is AdvancedSneakersActiveJob::BunnyPublisher, so the copy
# does not clash with the bunny-publisher gem if an application still loads it.
require 'advanced_sneakers_activejob/bunny_publisher/callbacks'
require 'advanced_sneakers_activejob/bunny_publisher/errors'
require 'advanced_sneakers_activejob/bunny_publisher/base'
require 'advanced_sneakers_activejob/bunny_publisher/mandatory'
