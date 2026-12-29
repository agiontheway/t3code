import { AuthAccessReadScope, AuthAccessWriteScope } from "@t3tools/contracts/auth";
import { EnvironmentHttpApi } from "@t3tools/contracts/environmentHttp";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpEffect from "effect/http/HttpEffect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import { requireEnvironmentScope } from "../auth/http.ts";
import * as SignalIntegration from "./SignalIntegration.ts";

/**
 * fork: Signal command routes. Settings endpoints use environment auth and
 * scopes; `trigger` is authenticated only by the binding token in the bearer
 * header, which the integration service checks.
 */
export const layerGroup = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "signal",
  Effect.fnUntraced(function* (handlers) {
    const signal = yield* SignalIntegration.SignalIntegration;
    return handlers
      .handle("get", () =>
        requireEnvironmentScope(AuthAccessReadScope).pipe(Effect.andThen(signal.get)),
      )
      .handle("choices", (args) =>
        requireEnvironmentScope(AuthAccessReadScope).pipe(
          Effect.andThen(signal.choices(args.params.threadId)),
        ),
      )
      .handle("configure", (args) =>
        requireEnvironmentScope(AuthAccessWriteScope).pipe(
          Effect.andThen(
            HttpEffect.appendPreResponseHandler((_request, response) =>
              Effect.succeed(HttpServerResponse.setHeader(response, "cache-control", "no-store")),
            ),
          ),
          Effect.andThen(signal.configure(args.payload)),
        ),
      )
      .handle("revoke", () =>
        requireEnvironmentScope(AuthAccessWriteScope).pipe(Effect.andThen(signal.revoke)),
      )
      .handle("trigger", (args) =>
        signal.trigger(
          args.payload,
          args.headers.authorization?.startsWith("Bearer ")
            ? args.headers.authorization.slice(7)
            : "",
        ),
      );
  }),
);

export const layer = layerGroup.pipe(Layer.provide(SignalIntegration.layer));
