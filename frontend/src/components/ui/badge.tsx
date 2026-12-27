import * as React from 'react'
import { cn } from '../../lib/utils'
export function Badge({className,...props}:React.ComponentProps<'span'>){return <span className={cn('inline-flex items-center gap-1.5 rounded-md border border-[#2a5e5a] bg-[#123a3d] px-2.5 py-1 text-[11px] font-bold tracking-wide text-[#6ee7d2]',className)} {...props}/>}
