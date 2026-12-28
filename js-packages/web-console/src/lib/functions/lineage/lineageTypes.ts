import type { Lineage as ProfilerLineage } from 'profiler-layout'
import type { Lineage } from '#lib/services/manager/index.ts'

// profiler-layout has a copy of the generated `Lineage` type. A type error here means that the two differ.
export const toProfilerLineage = (lineage: Lineage): ProfilerLineage => lineage
export const fromProfilerLineage = (lineage: ProfilerLineage): Lineage => lineage
