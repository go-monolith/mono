// The navigation of the site. A page that is not listed here is built and
// searchable, but not in the sidebar. A slug without a page fails the build.
export const sidebar = [
	{
		label: 'Getting Started',
		items: [
			{ label: '👋 Welcome', link: '/' },
			{ label: '🧭 Getting Started', slug: 'getting-started' },
			{ label: '📦 Installation', slug: 'getting-started/installation' },
			{ label: '⚡ Quick Start', slug: 'getting-started/quickstart' },
			{ label: '📁 Project Structure', slug: 'getting-started/project-structure' },
		],
	},
	{
		label: 'Core Concepts',
		items: [
			{ label: '🧠 Core Concepts', slug: 'core-concepts' },
			{ label: '📦 Modules', slug: 'core-concepts/modules' },
			{
				label: '🔌 Services',
				items: [
					{ label: 'Overview', slug: 'core-concepts/services' },
					{ label: 'Request-Reply Services', slug: 'core-concepts/services/request-reply' },
					{ label: 'Queue Group Services', slug: 'core-concepts/services/queue-group' },
					{ label: 'Stream Consumer Services', slug: 'core-concepts/services/stream-consumer' },
					{ label: 'Cron Services', slug: 'core-concepts/services/cron' },
					{ label: 'Channel Services', slug: 'core-concepts/services/channel' },
				],
			},
			{
				label: '🎤 Event Consumers',
				items: [
					{ label: 'Overview', slug: 'core-concepts/consumers' },
					{ label: 'Event Consumers (NATS Core)', slug: 'core-concepts/consumers/event-consumer' },
					{
						label: 'Event Stream Consumers (JetStream)',
						slug: 'core-concepts/consumers/event-stream-consumer',
					},
				],
			},
			{ label: '🔗 Inter-Module Communication', slug: 'core-concepts/inter-module-communication' },
			{ label: '📐 Architecture', slug: 'core-concepts/architecture' },
		],
	},
	{
		label: 'API Reference',
		items: [
			{ label: '📚 API Reference', slug: 'api' },
			{ label: '🚀 Framework', slug: 'api/framework' },
			{ label: '📦 Modules', slug: 'api/module' },
			{ label: '⚙️ Service Container', slug: 'api/container' },
			{ label: '📋 EventRegistry', slug: 'api/eventregistry' },
			{ label: '📡 EventBus', slug: 'api/eventbus' },
			{ label: '💾 Storage', slug: 'api/storage' },
			{ label: '🧩 Plugin API', slug: 'api/plugins' },
		],
	},
	{
		label: 'Middleware',
		items: [
			{ label: '🧬 Middleware', slug: 'middleware' },
			{ label: '📝 Access Log', slug: 'middleware/accesslog' },
			{ label: '🔍 Audit', slug: 'middleware/audit' },
			{ label: '🆔 Request ID', slug: 'middleware/requestid' },
		],
	},
	{
		label: 'Contrib',
		items: [
			{ label: '🎁 Contrib Middleware', slug: 'contrib' },
			{ label: '🔐 JWT', slug: 'contrib/jwt' },
			{ label: '🔭 OpenTelemetry', slug: 'contrib/otel' },
		],
	},
	{
		label: 'Plugins',
		items: [
			{ label: '🧰 Plugins', slug: 'plugins' },
			{ label: '🗂️ File Storage (fs-jetstream)', slug: 'plugins/fs-jetstream' },
			{ label: '🔑 Key-Value Storage (kv-jetstream)', slug: 'plugins/kv-jetstream' },
			{ label: '🛠️ Creating Custom Plugins', slug: 'plugins/creating-plugins' },
		],
	},
	{
		label: 'Guides',
		items: [
			{ label: '📖 Guides', slug: 'guides' },
			{ label: '🐛 Error Handling', slug: 'guides/error-handling' },
			{ label: '🧪 Testing', slug: 'guides/testing' },
			{ label: '🧱 Module Boundaries', slug: 'guides/module-boundaries' },
			{ label: '🌐 Clustering and Kubernetes', slug: 'guides/clustering' },
			{ label: '🎚️ Module Selection', slug: 'guides/module-selection' },
			{ label: '⬆️ Upgrading from v0.1.x to v0.2.x', slug: 'guides/upgrading' },
			{ label: '📃 Logging', slug: 'guides/logging' },
			{ label: '💾 Storage Backends', slug: 'guides/storage-backends' },
		],
	},
	{
		label: 'Extra Resources',
		items: [
			{ label: '📎 Extra Resources', slug: 'extra' },
			{ label: '🤔 FAQ', slug: 'extra/faq' },
			{ label: '☸️ Kubernetes Deployment Strategies', slug: 'extra/kubernetes-deployment' },
			{ label: '📊 Code Coverage', slug: 'extra/code-coverage' },
		],
	},
	{
		// Copied from /examples by scripts/sync-examples.mjs.
		label: 'Examples',
		items: [
			{ label: '🌱 Basic', slug: 'examples/basic' },
			{ label: '🏗️ Multi-Module', slug: 'examples/multi-module' },
			{ label: '📈 Analytics (Channel Services)', slug: 'examples/analytics' },
			{ label: '📣 Event Emitter', slug: 'examples/event-emitter' },
			{ label: '⏰ Cron Scheduler', slug: 'examples/cron-scheduler' },
			{ label: '🗒️ NATS Config File', slug: 'examples/nats-config' },
			{ label: "🔒 AutoTLS (ACME / Let's Encrypt)", slug: 'examples/auto-tls' },
			{ label: '🛳️ Kubernetes Cluster', slug: 'examples/k8s-cluster' },
		],
	},
];
