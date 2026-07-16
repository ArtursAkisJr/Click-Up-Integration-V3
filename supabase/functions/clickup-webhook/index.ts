// ClickUp webhook receiver: captures every event into public.clickup_events.
//
// Capture only — no parsing into task/time-entry tables here. Webhook payloads
// are lossy (no custom fields, no full task body), so sync_scripts/
// sync_incremental.py applies events by re-fetching from the ClickUp API and
// handles taskDeleted events. The previous version also wrote to silver.*
// tables; that never worked (PostgREST does not expose the silver schema) and
// listened for "taskTimeTracked", which ClickUp never sends
// (the real event is "taskTimeTrackedUpdated").
//
// Deploy: supabase functions deploy clickup-webhook --no-verify-jwt

import { createClient } from 'https://esm.sh/@supabase/supabase-js@2'

const supabase = createClient(
  Deno.env.get('SUPABASE_URL')!,
  Deno.env.get('SUPABASE_SERVICE_ROLE_KEY')!,
)

Deno.serve(async (req: Request) => {
  if (req.method !== 'POST') {
    return new Response('Method not allowed', { status: 405 })
  }

  let payload: any
  try {
    payload = await req.json()
  } catch {
    return new Response('Invalid JSON', { status: 400 })
  }

  const { error } = await supabase
    .from('clickup_events')
    .insert({
      event_type: payload.event ?? 'unknown',
      task_id: payload.task_id ?? null,
      webhook_id: payload.webhook_id ?? null,
      metadata: { history_items: payload.history_items ?? null },
      raw_payload: payload,
    })

  if (error) {
    console.error('Event insert error:', error)
    // Non-200 so ClickUp retries instead of dropping the event
    return new Response(JSON.stringify({ error: 'insert failed' }), { status: 500 })
  }

  return new Response(JSON.stringify({ received: true }), {
    status: 200,
    headers: { 'Content-Type': 'application/json' },
  })
})
