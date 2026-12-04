import type {
  EntrypointRetryOptions,
  FallbackDecoratorOptions,
  FallbackHandler,
  RejectionError,
  ResilienceEvents,
  ResiliencePolicy,
  WindowStats,
} from '@nestjs/resilience';

// Compile-time checks against the built declarations in `dist`, as a consumer
// sees them. Verified by `tsc -p tests/declarations` after `npm run build`.

// What public signatures name can be named by an app.
export type Named = [EntrypointRetryOptions, FallbackDecoratorOptions, FallbackHandler<string>, RejectionError, WindowStats];

// What the package marks as internal is not in its declarations.
export function internals(events: ResilienceEvents, policy: ResiliencePolicy) {
  // @ts-expect-error internal: only the package publishes events
  events.emit;
  // @ts-expect-error internal: how policies call each other
  policy.run;
  events.events$.subscribe();
  void policy.execute(async () => 1);
}
