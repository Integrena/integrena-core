import { z } from 'zod';
import { CalendarEventKind, PolicyFieldType } from '../../../domain';

const CalendarEventKindSchema = z.enum([
  CalendarEventKind.PUBLIC_HOLIDAY,
  CalendarEventKind.FESTIVAL,
  CalendarEventKind.WEATHER_MORATORIUM,
  CalendarEventKind.UTILITY_BLACKOUT,
]);

const PolicyFieldTypeSchema = z.enum([
  PolicyFieldType.STRING,
  PolicyFieldType.INTEGER,
  PolicyFieldType.BOOLEAN,
  PolicyFieldType.TIME_HHMM,
  PolicyFieldType.WEEKDAYS,
  PolicyFieldType.TIME_RANGES,
  PolicyFieldType.SELECT,
]);

export const PolicyFieldSpecWireSchema = z.object({
  key: z.string(),
  label: z.string(),
  field_type: PolicyFieldTypeSchema,
  section: z.string(),
  description: z.string(),
  required: z.boolean(),
  default_value: z.unknown().optional(),
  min_value: z.number().nullable(),
  max_value: z.number().nullable(),
  placeholder: z.string(),
  options: z.array(z.object({ value: z.string(), label: z.string() })),
});

export const PolicyTypeWireSchema = z.object({
  policy_type: z.string(),
  display_name: z.string(),
  description: z.string(),
  category: z.string(),
  default_config: z.record(z.string(), z.unknown()),
  fields: z.array(PolicyFieldSpecWireSchema),
});

export const PolicyTypeListWireSchema = z.object({
  items: z.array(PolicyTypeWireSchema),
});

export const PolicyWireSchema = z.object({
  id: z.string(),
  policy_key: z.string(),
  name: z.string(),
  policy_type: z.string(),
  description: z.string(),
  scope_json: z.record(z.string(), z.unknown()),
  config_json: z.record(z.string(), z.unknown()),
  version: z.number(),
  is_active: z.boolean(),
  updated_by: z.string(),
  created_at_utc: z.string(),
  updated_at_utc: z.string(),
});

export const PolicyListWireSchema = z.object({
  items: z.array(PolicyWireSchema),
});

export const DeletePolicyWireSchema = z.object({
  deleted: z.boolean(),
  policy_id: z.string(),
});

export const UtilityCalendarEventWireSchema = z.object({
  id: z.string(),
  event_date: z.string(),
  kind: CalendarEventKindSchema,
  name: z.string(),
  scope_feeder_id: z.string().nullable(),
  is_active: z.boolean(),
  created_at_utc: z.string(),
});

export const UtilityCalendarEventListWireSchema = z.object({
  items: z.array(UtilityCalendarEventWireSchema),
});

export const DeleteCalendarEventWireSchema = z.object({
  deleted: z.boolean(),
  event_id: z.string(),
});
