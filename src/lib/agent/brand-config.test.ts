import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";
import path from "node:path";
import { pathToFileURL } from "node:url";

const SRC_ROOT = path.resolve(process.cwd(), "src");
(
  nodeModule as unknown as {
    registerHooks: (hooks: {
      resolve: (
        specifier: string,
        context: unknown,
        nextResolve: (specifier: string, context: unknown) => unknown
      ) => unknown;
    }) => void;
  }
).registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      return { url: pathToFileURL(path.join(SRC_ROOT, `${specifier.slice(2)}.ts`)).href, shortCircuit: true };
    }
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !path.extname(specifier)
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const {
  InMemoryBrandConfigStore,
  formatBrandGreetingPrefix,
  isActionAllowedForBrand,
  resolveBrandLanguage,
  validateBrandConfig,
} = await import("./brand-config");

describe("G2 per-brand configuration", () => {
  it("enforces tenant and brand isolation in InMemoryBrandConfigStore", async () => {
    const store = new InMemoryBrandConfigStore();
    await store.upsertBrandConfig({
      tenantId: "tenant-a",
      brandId: "acme",
      supportedLanguages: ["ta", "en"],
      defaultLanguage: "ta",
      tone: "formal",
      allowedActions: ["reattempt", "prepaid"],
      reminderEnabled: false,
      allowDiscounts: false,
      allowRefunds: false,
      allowFreeDelivery: false,
    });

    const tenantAAcme = await store.getBrandConfig("tenant-a", "acme");
    const tenantBAcme = await store.getBrandConfig("tenant-b", "acme");
    const tenantAOther = await store.getBrandConfig("tenant-a", "other");

    assert.equal(tenantAAcme.defaultLanguage, "ta");
    assert.deepEqual(tenantAAcme.allowedActions, ["reattempt", "prepaid"]);
    assert.equal(tenantBAcme.defaultLanguage, "en");
    assert.equal(tenantBAcme.allowedActions.includes("rto"), true);
    assert.equal(tenantAOther.defaultLanguage, "en");
  });

  it("locks guardrails so discounts/refunds/freeDelivery cannot be enabled and opt_out cannot be disabled", () => {
    assert.throws(() =>
      validateBrandConfig({
        tenantId: "t1",
        brandId: "b1",
        supportedLanguages: ["en"],
        defaultLanguage: "en",
        tone: "warm",
        allowedActions: ["reattempt"],
        allowDiscounts: true,
      })
    );
    assert.throws(() =>
      validateBrandConfig({
        tenantId: "t1",
        brandId: "b1",
        supportedLanguages: ["en"],
        defaultLanguage: "en",
        tone: "warm",
        allowedActions: ["reattempt"],
        allowRefunds: true,
      })
    );
    assert.throws(() =>
      validateBrandConfig({
        tenantId: "t1",
        brandId: "b1",
        supportedLanguages: ["en"],
        defaultLanguage: "hi",
        tone: "warm",
        allowedActions: [],
      })
    );

    const restrictive = validateBrandConfig({
      tenantId: "t1",
      brandId: "b1",
      supportedLanguages: ["hi"],
      defaultLanguage: "hi",
      tone: "concise",
      allowedActions: [],
    });
    assert.equal(isActionAllowedForBrand(restrictive, "opt_out"), true);
    assert.equal(isActionAllowedForBrand(restrictive, "rto"), false);
    assert.equal(isActionAllowedForBrand(restrictive, "address_update"), false);
    assert.equal(resolveBrandLanguage(restrictive, "en"), "hi");
    assert.equal(resolveBrandLanguage(restrictive, "hindi"), "hi");
    assert.equal(formatBrandGreetingPrefix("concise", "en"), "");
    assert.equal(formatBrandGreetingPrefix("formal", "hi"), "नमस्कार!");
  });
});
