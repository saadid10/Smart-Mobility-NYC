import * as React from 'react'
import { Slot } from '@radix-ui/react-slot'
import { cva, type VariantProps } from 'class-variance-authority'
import { cn } from '../../lib/utils'

const buttonVariants=cva('inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-lg text-sm font-semibold transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#2dd4bf] disabled:pointer-events-none disabled:opacity-50',{
  variants:{variant:{default:'bg-[#2dd4bf] text-[#08222a] hover:bg-[#5eead4]',outline:'border border-[#31445d] bg-[#172438] text-[#dce8f3] hover:bg-[#20334b]',ghost:'text-[#94a3b8] hover:bg-[#1b2b40] hover:text-[#f1f5f9]'},size:{default:'h-10 px-4 py-2',sm:'h-8 px-3',icon:'h-9 w-9'}},defaultVariants:{variant:'default',size:'default'}
})
export function Button({className,variant,size,asChild=false,...props}:React.ComponentProps<'button'> & VariantProps<typeof buttonVariants> & {asChild?:boolean}){
  const Comp=asChild?Slot:'button'
  return <Comp data-slot="button" className={cn(buttonVariants({variant,size,className}))} {...props}/>
}
