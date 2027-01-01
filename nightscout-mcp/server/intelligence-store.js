import { MongoClient } from 'mongodb';
import { parseFoodlog, classifyFood, splitFoodItems, buildEpisode, PROCESSOR_VERSION } from './meal-intelligence.js';
import { timestampMs } from './nightscout.js';

const collections = ['source_events','food_entities','food_aliases','meals','meal_episodes','food_statistics','processing_state','processing_errors'];
const sourceId = row => String(row._id ?? `${timestampMs(row)}:${row.eventType ?? ''}:${row.carbs ?? ''}:${row.insulin ?? ''}:${row.notes ?? ''}`);
const timeQuery = (field, start, end) => ({ [`find[${field}][$gte]`]: field === 'date' ? start : new Date(start).toISOString(), [`find[${field}][$lte]`]: field === 'date' ? end : new Date(end).toISOString(), count: 5000 });
async function fetchRanges(ns,path,field,start,end,chunkDays){const rows=[];const step=chunkDays*86400000;for(let a=start;a<=end;a+=step)rows.push(...await ns.get(path,timeQuery(field,a,Math.min(end,a+step-1))));return rows;}
export class IntelligenceStore {
  constructor(config, nightscout, client = new MongoClient(config.intelligence_mongodb_url, { serverSelectionTimeoutMS: 5000 })) { this.config=config;this.ns=nightscout;this.client=client;this.db=client.db(config.intelligence_database); }
  async connect() {
    await this.client.connect();
    for (const n of collections) await this.db.createCollection(n).catch(e=>{if(e.codeName!=='NamespaceExists')throw e;});
    await Promise.all([
      this.db.collection('source_events').createIndex({'source.collection':1,'source.id':1},{unique:true,name:'unique_source_event'}),
      this.db.collection('food_aliases').createIndex({normalized_alias:1},{unique:true,name:'unique_food_alias'}),
      this.db.collection('meals').createIndex({timestamp:-1}), this.db.collection('meals').createIndex({'food_items.entity_id':1,timestamp:-1}),
      this.db.collection('meal_episodes').createIndex({meal_id:1},{unique:true}), this.db.collection('meal_episodes').createIndex({'food_items.entity_id':1,timestamp:-1}),
      this.db.collection('food_statistics').createIndex({key:1},{unique:true}), this.db.collection('processing_state').createIndex({name:1},{unique:true}),
      this.db.collection('processing_errors').createIndex({at:-1}),
    ]);
    return this;
  }
  async process(options={}) {
    try { return await this.processWindow(options); }
    catch(error) { await this.db.collection('processing_errors').insertOne({at:new Date(),processor_version:PROCESSOR_VERSION,stage:'processing',message:'Processing failed; details withheld to protect credentials and health data.'}).catch(()=>{}); throw error; }
  }
  async processWindow({days=30,force=false}={}) {
    const end=Date.now(), state=await this.db.collection('processing_state').findOne({name:'nightscout_treatments'});
    const start=!force&&state?.checkpoint_at?Math.max(end-days*86400000,new Date(state.checkpoint_at).getTime()-6*3600000):end-days*86400000;
    const treatments=await fetchRanges(this.ns,'treatments.json','created_at',start,end,1);
    const meals=treatments.map(parseFoodlog).filter(Boolean);
    const entries=await fetchRanges(this.ns,'entries/sgv.json','date',start-this.config.intelligence_pre_minutes*60000,end,6);
    const deviceStatuses=await fetchRanges(this.ns,'devicestatus.json','created_at',start-30*60000,end,1);
    const source=this.db.collection('source_events'), foodEntities=this.db.collection('food_entities'),aliases=this.db.collection('food_aliases'), mealCol=this.db.collection('meals'), episodes=this.db.collection('meal_episodes');
    const sparse=treatments.filter(x=>parseFoodlog(x)||Number.isFinite(x.carbs)||Number.isFinite(x.insulin));
    for(const row of sparse){const t=timestampMs(row);if(t===null)continue;const doc={_id:`treatments:${sourceId(row)}`,source:{database:'nightscout',collection:'treatments',id:sourceId(row)},type:parseFoodlog(row)?'food_log':Number.isFinite(row.carbs)?'carb_or_meal':'insulin',timestamp:new Date(t),data:{eventType:row.eventType??null,carbs_g:Number.isFinite(row.carbs)?row.carbs:null,insulin_units:Number.isFinite(row.insulin)?row.insulin:null,notes:row.notes??null},processor_version:PROCESSOR_VERSION,schema_version:1};await source.updateOne({_id:doc._id},{$set:doc},{upsert:true});}
    for(const meal of meals){
      const associatedCarbs=treatments.filter(x=>Number.isFinite(x.carbs)&&timestampMs(x)!==null&&Math.abs(timestampMs(x)-meal.timestamp.getTime())<=15*60000);
      if(meal.reported_carbs_g===null&&associatedCarbs.length)meal.reported_carbs_g=associatedCarbs.reduce((n,x)=>n+x.carbs,0);
      const rawItems=splitFoodItems(meal.raw_description),foodItems=[];
      for(const rawItem of rawItems){const classification=classifyFood(rawItem),normalized_alias=rawItem.toLowerCase().normalize('NFKC').replace(/[^\p{L}\p{N}]+/gu,' ').trim().replace(/\s+/g,' ');let alias=await aliases.findOne({normalized_alias});
        if(!alias){const canonical=classification.canonical_name;await foodEntities.updateOne({_id:canonical},{$setOnInsert:{_id:canonical,name:canonical,categories:classification.categories,properties:classification.properties,processor_version:PROCESSOR_VERSION,schema_version:1,created_at:new Date()}},{upsert:true});await aliases.updateOne({normalized_alias},{$setOnInsert:{normalized_alias,raw_alias:rawItem,entity_id:canonical,source:'deterministic',confidence:classification.confidence,processor_version:PROCESSOR_VERSION}},{upsert:true});alias=await aliases.findOne({normalized_alias});}
        foodItems.push({entity_id:alias.entity_id,raw_item:rawItem,categories:classification.categories,properties:classification.properties,confidence:classification.confidence});}
      const confidence=foodItems.length?Math.min(...foodItems.map(x=>x.confidence)):0;const _id=`foodlog:${meal.source_id}`;Object.assign(meal,{_id,food_items:foodItems,classification:{source:'deterministic',version:'deterministic-v1',confidence},processor_version:PROCESSOR_VERSION,schema_version:1,status:'pending'});
      await mealCol.updateOne({_id},{$set:meal},{upsert:true});
      const pre=this.config.intelligence_pre_minutes,post=this.config.intelligence_post_minutes;
      const related=treatments.filter(x=>{const t=timestampMs(x);return t!==null&&t>=meal.timestamp.getTime()-pre*60000&&t<=meal.timestamp.getTime()+post*60000;});
      const episode=buildEpisode({...meal,_id},related,entries,{now:end,deviceStatuses,preMinutes:pre,postMinutes:post,gapMinutes:this.config.intelligence_cgm_gap_minutes,highThreshold:this.config.intelligence_high_threshold_mmol_l,severeHighThreshold:this.config.intelligence_severe_high_mmol_l,lowThreshold:this.config.intelligence_low_threshold_mmol_l});episode.food_items=meal.food_items;episode.raw_description=meal.raw_description;episode.meal_type=meal.meal_type;episode.reported_carbs_g=meal.reported_carbs_g;
      await episodes.updateOne({meal_id:_id},{$set:episode},{upsert:true});await mealCol.updateOne({_id},{$set:{status:episode.quality.status}});
    }
    await this.db.collection('processing_state').updateOne({name:'nightscout_treatments'},{$set:{name:'nightscout_treatments',checkpoint_at:new Date(end),last_window_start:new Date(start),processor_version:PROCESSOR_VERSION,records_seen:treatments.length,updated_at:new Date()}},{upsert:true});
    await this.refreshStatistics();
    return {meals:meals.length,episodes:meals.length,source_events:sparse.length};
  }
  async refreshStatistics(){
    const episodes=this.db.collection('meal_episodes'),stats=this.db.collection('food_statistics');
    const ids=await episodes.distinct('food_items.entity_id');
    const quantile=(a,q)=>{if(!a.length)return null;const pos=(a.length-1)*q,lo=Math.floor(pos),hi=Math.ceil(pos);return a[lo]+(a[hi]-a[lo])*(pos-lo);};
    for(const id of ids){const rows=await episodes.find({'food_items.entity_id':id,'quality.status':'complete'}).toArray(),vals=rows.map(x=>x.response?.peak_excursion_mmol_l).filter(Number.isFinite).sort((a,b)=>a-b);const patterns={};for(const row of rows)for(const p of row.response?.patterns||[])patterns[p]=(patterns[p]||0)+1;const insulin=rows.map(x=>x.insulin?.total_units).filter(Number.isFinite).sort((a,b)=>a-b);await stats.updateOne({key:`food:${id}`},{$set:{key:`food:${id}`,entity_id:id,count:rows.length,date_range:rows.length?{from:rows.reduce((a,x)=>x.timestamp<a?x.timestamp:a,rows[0].timestamp),to:rows.reduce((a,x)=>x.timestamp>a?x.timestamp:a,rows[0].timestamp)}:null,peak_excursion_mmol_l:{median:quantile(vals,.5),q1:quantile(vals,.25),q3:quantile(vals,.75)},pattern_counts:patterns,insulin_history:{episodes_with_recorded_bolus:insulin.length,total_units_median:quantile(insulin,.5)},filters:{complete_only:true,includes_confounded:true},processor_version:PROCESSOR_VERSION,schema_version:1,updated_at:new Date()}},{upsert:true});}
  }
  async close(){await this.client.close();}
}
