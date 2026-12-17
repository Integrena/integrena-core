import { z } from 'zod';
import {
  WebhookDispatchMode,
  WebhookPayloadSemantic,
  WebhookVerificationStrategy,
} from '../../../domain';

const WebhookVerificationStrategySchema = z.enum([
  WebhookVerificationStrategy.HMAC_SHA256,
  WebhookVerificationStrategy.BEARER_TOKEN,
  WebhookVerificationStrategy.SHARED_HEADER_SECRET,
  WebhookVerificationStrategy.MUTUAL_TLS,
]);

const WebhookPayloadSemanticSchema = z.enum([
  WebhookPayloadSemantic.DATA,
  WebhookPayloadSemantic.COMMAND,
]);

const WebhookDispatchModeSchema = z.enum([
  WebhookDispatchMode.SYNC_ENTITY,
  WebhookDispatchMode.START_WORKFLOW,
  WebhookDispatchMode.SIGNAL_WORKFLOW,
]);

export const WebhookEventRouteWireSchema = z.object({
  id: z.string(),
  endpoint_id: z.string(),
  event_pattern: z.string(),
  payload_semantic: WebhookPayloadSemanticSchema,
  dispatch_mode: WebhookDispatchModeSchema,
  target_ref: z.string(),
  correlation_key_path: z.string().nullable(),
  priority: z.number(),
  is_active: z.boolean(),
  created_at_utc: z.string(),
});

export const WebhookEndpointWireSchema = z.object({
  id: z.string(),
  endpoint_slug: z.string(),
  ingress_path: z.string(),
  name: z.string(),
  description: z.string(),
  verification_strategy: WebhookVerificationStrategySchema,
  primary_secret_ref: z.string().nullable(),
  secondary_secret_ref: z.string().nullable(),
  allowed_mtls_subject: z.string().nullable(),
  secret_rotated_at_utc: z.string().nullable(),
  bound_connection_id: z.string().nullable(),
  is_active: z.boolean(),
  event_routes: z.array(WebhookEventRouteWireSchema),
  created_at_utc: z.string(),
  updated_at_utc: z.string(),
});

export const WebhookEndpointListWireSchema = z.object({
  items: z.array(WebhookEndpointWireSchema),
});
