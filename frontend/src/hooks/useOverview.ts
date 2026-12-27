import { useEffect, useState } from 'react'
import { dashboardService } from '../services/dashboardService'
import type { DashboardFilters, OverviewData } from '../types/dashboard'

interface Result { key:string; data:OverviewData|null; error:string|null }

export function useOverview(filters:DashboardFilters){
  const [result,setResult]=useState<Result>({key:'',data:null,error:null})
  const [retryCount,setRetryCount]=useState(0)
  const {startDate,endDate,borough,zoneId,hour}=filters
  const key=[startDate,endDate,borough??'',zoneId??'',hour??'',retryCount].join('|')
  useEffect(()=>{
    const controller=new AbortController()
    dashboardService.getOverview({startDate,endDate,borough,zoneId,hour},controller.signal)
      .then(data=>{if(!controller.signal.aborted)setResult({key,data,error:null})})
      .catch(cause=>{if(!controller.signal.aborted)setResult({key,data:null,error:cause instanceof Error?cause.message:'Overview data could not be loaded.'})})
    return()=>controller.abort()
  },[startDate,endDate,borough,zoneId,hour,key])
  const current=result.key===key
  return {data:current?result.data:null,error:current?result.error:null,loading:!current,retry:()=>setRetryCount(value=>value+1)}
}
