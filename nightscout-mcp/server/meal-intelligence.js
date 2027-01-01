import { timestampMs } from './nightscout.js';

export const PROCESSOR_VERSION = '0.1.0';
const clean = value => typeof value === 'string' ? value.trim() : '';
export function parseFoodlog(treatment) {
  if (!/foodlog/i.test(`${treatment?.enteredBy || ''} ${treatment?.notes || ''}`)) return null;
  const fields = {};
  for (const piece of String(treatment.notes || '').split('|').slice(1)) {
    const at = piece.indexOf(':');
    if (at > 0) fields[piece.slice(0, at).trim().toLowerCase()] = piece.slice(at + 1).trim();
  }
  const raw = clean(fields.description || fields.food || fields.item);
  const timestamp = timestampMs(treatment);
  if (!raw || timestamp === null) return null;
  return { source_id: String(treatment._id ?? `${timestamp}:${raw}`), timestamp: new Date(timestamp), raw_description: raw,
    meal_type: clean(fields.meal) || null, alcohol: clean(fields.alcohol) || null,
    reported_carbs_g: Number.isFinite(Number(treatment.carbs)) && treatment.carbs !== null ? Number(treatment.carbs) : null,
    protein_g: Number.isFinite(Number(treatment.protein)) ? Number(treatment.protein) : null,
    fat_g: Number.isFinite(Number(treatment.fat)) ? Number(treatment.fat) : null };
}
export function classifyFood(raw) {
  const normalized = raw.toLowerCase().normalize('NFKC').replace(/[^\p{L}\p{N}]+/gu, ' ').trim().replace(/\s+/g, ' ');
  const tokens = normalized.split(' ').filter(t => !/^\d+(g|gram|grams)?$/.test(t) && !['large','small','medium','extra'].includes(t));
  const canonical = tokens.join(' ') || normalized;
  const categories = [];
  if (/croissant|bread|bun|toast|bagel|wrap/.test(canonical)) categories.push('grain', 'baked_goods');
  if (/ham|chicken|beef|pork|fish|salmon|egg/.test(canonical)) categories.push('protein', 'animal_product');
  if (/rice|sushi|inari/.test(canonical)) categories.push('grain', 'rice_dish');
  if (/fries|chips|potato/.test(canonical)) categories.push('starchy_vegetable');
  if (!categories.length) categories.push('unclassified');
  return { canonical_name: canonical, categories, properties: [], confidence: 0.45, classifier: 'deterministic-v1' };
}
export function splitFoodItems(raw) {
  return clean(raw).split(/\s+(?:and|with)\s+|\s*[,;+]\s*/i).map(x=>x.trim()).filter(Boolean).slice(0,12);
}
const validGlucose = row => Number.isFinite(row.sgv) && row.sgv >= 20 && row.sgv <= 1000 && timestampMs(row) !== null;
const mmol = mg => Math.round(mg / 18.0182 * 10) / 10;
const median = xs => xs.length ? [...xs].sort((a,b)=>a-b)[Math.floor(xs.length/2)] : null;
export function buildEpisode(meal, treatments, entries, { now = Date.now(), preMinutes = 90, postMinutes = 360, gapMinutes = 15, highThreshold = 10, severeHighThreshold = 13.9, lowThreshold = 3.9, deviceStatuses = [] } = {}) {
  const t0 = meal.timestamp.getTime(), from = t0 - preMinutes*60000, to = t0 + postMinutes*60000;
  const curve = entries.filter(validGlucose).map(row => ({ at: timestampMs(row), glucose_mg_dl: row.sgv }))
    .filter(p => p.at >= from && p.at <= to).sort((a,b)=>a.at-b.at)
    .map(p => ({ minute: Math.round((p.at-t0)/60000), glucose_mmol_l: mmol(p.glucose_mg_dl) }));
  const base = curve.filter(p => p.minute >= -30 && p.minute < 0).map(p=>p.glucose_mmol_l);
  const baseline = median(base);
  const status=deviceStatuses.map(s=>({s,t:timestampMs(s)})).filter(x=>x.t!==null&&x.t<=t0&&x.t>=t0-30*60000).sort((a,b)=>b.t-a.t)[0]?.s;
  const iob=status?.loop?.iob??status?.openaps?.iob??null,cob=status?.loop?.cob??status?.openaps?.cob??null;
  const at = minute => { const p=curve.find(x=>x.minute>=minute && x.minute<=minute+15); return p?.glucose_mmol_l ?? null; };
  const positive = curve.filter(p=>p.minute>=0);
  const peak = positive.length ? positive.reduce((a,b)=>b.glucose_mmol_l>a.glucose_mmol_l?b:a) : null;
  const nadir = positive.length ? positive.reduce((a,b)=>b.glucose_mmol_l<a.glucose_mmol_l?b:a) : null;
  const boluses = treatments.filter(x => Number.isFinite(x.insulin) && timestampMs(x)!==null && timestampMs(x)>=t0-90*60000 && timestampMs(x)<=t0+240*60000)
    .map(x=>({ at:new Date(timestampMs(x)), minute:Math.round((timestampMs(x)-t0)/60000), units:x.insulin,
      event_type:x.eventType||null, likely_role:timestampMs(x)<=t0+30*60000?'meal_or_prebolus':'possible_correction' }));
  const otherCarbs = treatments.filter(x=>Number.isFinite(x.carbs)&&timestampMs(x)!==null&&String(x._id)!==meal.source_id&&Math.abs(timestampMs(x)-t0)>15*60000&&timestampMs(x)>=t0&&timestampMs(x)<=t0+postMinutes*60000);
  const overlappingMeals=treatments.filter(x=>/foodlog/i.test(`${x.enteredBy||''} ${x.notes||''}`)&&timestampMs(x)!==null&&String(x._id)!==meal.source_id&&Math.abs(timestampMs(x)-t0)<=120*60000);
  const corrections=boluses.filter(x=>/correction/i.test(x.event_type||''));
  const exercise=treatments.filter(x=>/exercise/i.test(`${x.eventType||''} ${x.notes||''}`)&&timestampMs(x)!==null&&timestampMs(x)>=t0-120*60000&&timestampMs(x)<=t0+postMinutes*60000);
  const gaps=[]; for(let i=1;i<curve.length;i++) if(curve[i].minute-curve[i-1].minute>gapMinutes) gaps.push({from_minute:curve[i-1].minute,to_minute:curve[i].minute});
  const postReady=now>=t0+postMinutes*60000;
  const flags=[];
  if(otherCarbs.length) flags.push('additional_carbs');
  if(overlappingMeals.length) flags.push('overlapping_meal');
  if(corrections.length) flags.push('correction_bolus_recorded');
  if(exercise.length) flags.push('exercise_recorded');
  if(meal.alcohol && !/^none|no|false$/i.test(meal.alcohol)) flags.push('alcohol_recorded');
  if(gaps.length) flags.push('cgm_gaps');
  if(!boluses.length) flags.push('insulin_missing_or_ambiguous');
  if(!baseline) flags.push('baseline_missing');
  const classification=meal.classification || classifyFood(meal.raw_description);
  const localPeaks=positive.filter((p,i)=>i>0&&i<positive.length-1&&p.glucose_mmol_l>=positive[i-1].glucose_mmol_l+0.6&&p.glucose_mmol_l>=positive[i+1].glucose_mmol_l+0.6);
  const patterns=[];
  if(peak&&peak.minute<=60&&baseline&&peak.glucose_mmol_l-baseline>=2)patterns.push('early_spike');
  if(peak&&peak.minute>=120&&baseline&&peak.glucose_mmol_l-baseline>=2)patterns.push('late_rise');
  if(localPeaks.length>=2&&localPeaks.at(-1).minute-localPeaks[0].minute>=45)patterns.push('double_peak');
  if(nadir&&nadir.minute>=120&&nadir.glucose_mmol_l<lowThreshold)patterns.push('late_low');
  return { _id:meal._id, meal_id:meal._id, timestamp:meal.timestamp, processor_version:PROCESSOR_VERSION, schema_version:1,
    window:{start:new Date(from),end:new Date(to),pre_minutes:preMinutes,post_minutes:postMinutes},
    glucose_curve:curve, baseline:{glucose_mmol_l:baseline, trend_mmol_l_per_min:base.length>1?(base.at(-1)-base[0])/30:null,iob:Number.isFinite(iob)?iob:null,cob:Number.isFinite(cob)?cob:null,device_status_at:status?new Date(timestampMs(status)):null},
    insulin:{boluses,total_units:boluses.reduce((s,b)=>s+b.units,0)},
    response:{glucose_30m:at(30),glucose_60m:at(60),glucose_90m:at(90),glucose_120m:at(120),glucose_180m:at(180),glucose_240m:at(240),glucose_360m:at(360),
      peak_mmol_l:peak?.glucose_mmol_l??null, peak_minute:peak?.minute??null, peak_excursion_mmol_l:peak&&baseline?Math.round((peak.glucose_mmol_l-baseline)*10)/10:null,
      nadir_mmol_l:nadir?.glucose_mmol_l??null,nadir_minute:nadir?.minute??null,patterns,
      auc_above_baseline_0_2h:auc(positive,baseline,120),auc_above_baseline_0_4h:auc(positive,baseline,240),minutes_above_threshold_0_4h:durationAbove(positive,highThreshold,240),minutes_above_severe_threshold_0_4h:durationAbove(positive,severeHighThreshold,240),minutes_below_low_threshold_0_4h:durationBelow(positive,lowThreshold,240),thresholds:{high_mmol_l:highThreshold,severe_high_mmol_l:severeHighThreshold,low_mmol_l:lowThreshold}},
    confounders:{flags,additional_carbs:otherCarbs.map(x=>({at:new Date(timestampMs(x)),carbs_g:x.carbs})),overlapping_meals:overlappingMeals.map(x=>({at:new Date(timestampMs(x)),notes:x.notes||null})),correction_boluses:corrections,alcohol:meal.alcohol||null,exercise:exercise.map(x=>({at:new Date(timestampMs(x)),event_type:x.eventType||null})),cgm_gaps:gaps},
    quality:{status:postReady?'complete':'pending',usable:postReady&&!!baseline&&curve.length>=4,coverage_points:curve.length,post_window_complete:postReady} };
}
function auc(points, baseline, maxMinute) { if(!baseline)return null; const ps=points.filter(p=>p.minute>=0&&p.minute<=maxMinute);let sum=0;for(let i=1;i<ps.length;i++){const dx=ps[i].minute-ps[i-1].minute;if(dx<=15)sum+=(Math.max(0,ps[i].glucose_mmol_l-baseline)+Math.max(0,ps[i-1].glucose_mmol_l-baseline))*dx/2;}return Math.round(sum*10)/10; }
function durationAbove(points, threshold, maxMinute) { return duration(points,p=>p>=threshold,maxMinute); }
function durationBelow(points, threshold, maxMinute) { return duration(points,p=>p<threshold,maxMinute); }
function duration(points, predicate, maxMinute) { let n=0;for(let i=1;i<points.length;i++){const a=points[i-1],b=points[i],dx=b.minute-a.minute;if(dx<=15&&b.minute<=maxMinute&&predicate(a.glucose_mmol_l)&&predicate(b.glucose_mmol_l))n+=dx;}return n; }
