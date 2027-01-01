import { loadConfig } from './config.js';
import { Nightscout } from './nightscout.js';
import { IntelligenceStore } from './intelligence-store.js';
const days = Number(process.argv[2] || 365);
if (!Number.isInteger(days) || days < 1 || days > 3650) throw new Error('Usage: npm run meal-reprocess -- [days: 1..3650]');
const config=loadConfig();
if(!config.intelligence_mongodb_url)throw new Error('Configure intelligence_mongodb_url before reprocessing.');
const store=await new IntelligenceStore(config,new Nightscout(config)).connect();
try{const result=await store.process({days,force:true});console.log(`Reprocessed ${result.meals} meals and ${result.source_events} relevant source events for ${days} days.`);}finally{await store.close();}
