// Toutes les valeurs proviennent des rapports d'octobre 2026; les heures non documentées sont omises.
// Archive de démonstration uniquement : le service de production n'importe pas ce module.
export const overviewFixture = {
  kpi: { totalPickups:4359650, geographicZones:263, peakDemandHour:{hour:18,pickups:307005}, modelR2:0.9593, period:'October 2026' },
  hourlyDemand: [
    {hour:4,pickups:36551,status:'verified'}, {hour:5,pickups:38799,status:'verified'},
    {hour:17,pickups:284457,status:'verified'}, {hour:18,pickups:307005,status:'verified'},
    {hour:19,pickups:284382,status:'verified'}, {hour:21,pickups:273361,status:'verified'},
  ],
  topZones: [
    {rank:1,locationId:237,name:'Upper East Side South',borough:'Manhattan',pickups:203040},
    {rank:2,locationId:236,name:'Upper East Side North',borough:'Manhattan',pickups:181328},
    {rank:3,locationId:161,name:'Midtown Center',borough:'Manhattan',pickups:172034},
    {rank:4,locationId:132,name:'JFK Airport',borough:'Queens',pickups:152277},
    {rank:5,locationId:142,name:'Lincoln Square East',borough:'Manhattan',pickups:135645},
    {rank:6,locationId:162,name:'Midtown East',borough:'Manhattan',pickups:128046},
    {rank:7,locationId:79,name:'East Village',borough:'Manhattan',pickups:122100},
    {rank:8,locationId:186,name:'Penn Station/Madison Sq West',borough:'Manhattan',pickups:121572},
    {rank:9,locationId:138,name:'LaGuardia Airport',borough:'Queens',pickups:116479},
    {rank:10,locationId:230,name:'Times Sq/Theatre District',borough:'Manhattan',pickups:115949},
  ],
  forecast: {model:'GBT',mae:4.858,rmse:13.704,r2:0.9593,split:'Test · October 2026'},
  sourceNote:'Source: docs/step4_analytics_report.md; docs/consolidation_step5.md',
}
