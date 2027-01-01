import { loadConfig } from './config.js';
import { createApp } from './app.js';
import { Nightscout } from './nightscout.js';
import { IntelligenceStore } from './intelligence-store.js';
try {
  const config = loadConfig();
  let intelligenceStore = null;
  if (config.intelligence_mongodb_url) {
    const candidate = new IntelligenceStore(config, new Nightscout(config));
    try {
      intelligenceStore = await candidate.connect();
      const run = () => intelligenceStore.process({ days: 30 }).catch(() => console.error('Meal preprocessing failed; source credentials and records were not logged.'));
      void run();
      setInterval(run, config.intelligence_poll_minutes * 60000).unref();
    } catch {
      await candidate.close().catch(()=>{});
      console.error('Meal intelligence database unavailable; existing Nightscout MCP tools remain available.');
    }
  }
  const { app } = createApp(config, { dataDir: process.env.DATA_DIR || '/data', intelligenceStore });
  const server = app.listen(8099, '0.0.0.0', () => console.log('Nightscout read-only MCP listening on port 8099'));
  server.requestTimeout = 15000;
  server.headersTimeout = 10000;
  for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, () => {
    server.close(async () => { await intelligenceStore?.close(); process.exit(0); });
    setTimeout(() => process.exit(1), 5000).unref();
  });
} catch {
  console.error('Startup failed. Check the documented required options, HTTPS URL, independent 32-character secrets, and data directory permissions. Configuration values are not logged.');
  process.exit(1);
}
