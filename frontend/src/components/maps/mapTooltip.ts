export interface MapTooltipContent {
  title: string
  subtitle: string
  metric: string
  value: string
  unit: string
  period: string
  details?: { label: string; value: string }[]
}

/** Build tooltip content with text nodes so TLC names never become executable HTML. */
export function mapTooltip(content: MapTooltipContent): HTMLElement {
  const root = document.createElement('div')
  root.className = 'smart-map-tooltip'
  const title = document.createElement('strong')
  title.className = 'smart-map-tooltip__title'
  title.textContent = content.title
  root.append(title)
  const subtitle = document.createElement('div')
  subtitle.className = 'smart-map-tooltip__secondary'
  subtitle.textContent = content.subtitle
  root.append(subtitle)
  const metric = document.createElement('div')
  metric.className = 'smart-map-tooltip__metric'
  const label = document.createElement('span')
  label.textContent = content.metric
  const value = document.createElement('strong')
  value.textContent = content.value
  metric.append(label, value)
  root.append(metric)
  const unit = document.createElement('div')
  unit.className = 'smart-map-tooltip__secondary smart-map-tooltip__unit'
  unit.textContent = content.unit
  root.append(unit)
  if (content.details?.length) {
    const details = document.createElement('div')
    details.className = 'smart-map-tooltip__details'
    for (const detail of content.details) {
      const row = document.createElement('div')
      const name = document.createElement('span')
      name.textContent = detail.label
      const amount = document.createElement('span')
      amount.textContent = detail.value
      row.append(name, amount)
      details.append(row)
    }
    root.append(details)
  }
  const period = document.createElement('div')
  period.className = 'smart-map-tooltip__period'
  period.textContent = content.period
  root.append(period)
  return root
}

export const mapNumber = (value: number | null | undefined, digits = 1) =>
  value == null ? 'Unavailable' : value.toLocaleString('en-US', { maximumFractionDigits: digits })
