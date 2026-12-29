import { CROSS_PROVIDER_AGENT_TARGET_DRIVERS } from "@t3tools/contracts/crossProviderAgent";
import { type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { isProviderAvailable, type ServerProvider } from "@t3tools/contracts/server";
import { type CrossProviderAgentRoutes } from "@t3tools/contracts/settings";

/**
 * A provider instance the cross-provider tools may target, resolved against
 * live provider snapshots. `eligible` is the server-authoritative answer;
 * clients only render it.
 */
export interface CrossProviderAgentResolvedRoute {
  readonly providerInstanceId: ProviderInstanceId;
  readonly provider: ServerProvider;
  /** Model slugs the route permits; empty means every slug in the catalog. */
  readonly models: ReadonlyArray<string>;
}

/**
 * Instances a route can be generated for: supported driver, available,
 * enabled, installed, and not explicitly signed out. API-key-backed instances
 * (an OpenRouter-backed Codex instance, for example) report `unknown` rather
 * than `authenticated`, and they are legitimate targets.
 */
function isCrossProviderAgentCandidate(provider: ServerProvider): boolean {
  return (
    CROSS_PROVIDER_AGENT_TARGET_DRIVERS.includes(provider.driver) &&
    isProviderAvailable(provider) &&
    provider.enabled &&
    provider.installed &&
    provider.auth.status !== "unauthenticated"
  );
}

/**
 * Generated defaults: every candidate instance, all of its catalog models.
 * This is what an empty `crossProviderAgentRoutes` means and what
 * "Restore defaults" writes back.
 */
export function deriveDefaultCrossProviderAgentRoutes(
  providers: ReadonlyArray<ServerProvider>,
): CrossProviderAgentRoutes {
  return Object.fromEntries(
    providers
      .filter(isCrossProviderAgentCandidate)
      .map((provider) => [provider.instanceId, { enabled: true, models: [] as string[] }]),
  );
}

/**
 * Effective routes: explicit settings when present (only candidates that the
 * user left enabled), otherwise the generated defaults. An explicit route for
 * an instance that is no longer a candidate is dropped, never widened.
 */
export function resolveCrossProviderAgentRoutes(
  routes: CrossProviderAgentRoutes,
  providers: ReadonlyArray<ServerProvider>,
): ReadonlyArray<CrossProviderAgentResolvedRoute> {
  const explicit = Object.keys(routes).length > 0;
  const resolved: CrossProviderAgentResolvedRoute[] = [];
  for (const provider of providers) {
    if (!isCrossProviderAgentCandidate(provider)) continue;
    const route = routes[provider.instanceId];
    if (explicit && (route === undefined || !route.enabled)) continue;
    resolved.push({
      providerInstanceId: provider.instanceId,
      provider,
      models: route?.models ?? [],
    });
  }
  return resolved;
}
