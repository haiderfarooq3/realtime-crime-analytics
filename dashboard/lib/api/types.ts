/** Shared TypeScript types for API response shapes. */

export interface Alert {
  id:              number
  district:        number
  alert_timestamp: string
  event_count:     number
  threshold:       number
  severity:        'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL'
  window_seconds:  number
  message:         string | null
  created_at:      string
}

export interface KpiData {
  total_crimes:    number
  total_arrests:   number
  arrest_rate:     number
  active_alerts:   number
  top_crime_type:  string
  hottest_district: number | null
}

export interface TrendPoint {
  label:       string
  count:       number
  primary_type?: string
}

export interface Hotspot {
  cluster_id:   number
  centroid_lat: number
  centroid_lon: number
  crime_count:  number
  radius_km:    number | null
  top_crime_type: string | null
}

export interface HotspotAssignment {
  case_number:   string
  primary_type:  string
  latitude:      number
  longitude:     number
}

export interface ViolenceSummary {
  dimension:          string
  month:              string | null
  district:           number | null
  community_area:     number | null
  homicide_count:     number
  nonfatal_count:     number
  gunshot_count:      number
  total_incidents:    number
  gunshot_proportion: number | null
}

export interface CorrelationRow {
  correlation_name: string
  group_by:         string
  group_value:      string
  metric_a_name:    string
  metric_a_value:   number
  metric_b_name:    string
  metric_b_value:   number
  pearson_r:        number | null
}

export interface ArrestRate {
  group_by:     string
  group_value:  string
  total_crimes: number
  total_arrests:number
  arrest_rate:  number
}

export interface OffenderDensity {
  district:          number | null
  total_offenders:   number
  minor_victim_count:number
  district_name:     string | null
  station_address:   string | null
}

export interface ApiError {
  error:  string
  status: 'no_data' | 'error'
}

export type ApiResponse<T> = T | ApiError

export function isApiError(v: unknown): v is ApiError {
  return typeof v === 'object' && v !== null && 'error' in v
}
