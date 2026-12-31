/**
 * G1: Evaluation harness supporting the 300-conversation `sample_conversations.jsonl`
 * gold-outcome schema documented in `docs/conversation-agent-design.md` Section 9.
 *
 * Evaluates all 9 `gold.action` outcomes, language matching, `STOP` compliance,
 * `must_reject_pincode` guardrails, invalid-action & false-write-back rates,
 * resolution/rescue rates, and INR cost per conversation / verified rescued shipment.
 */

import { z } from "zod";
import { validatePincodeFormat } from "../agent/rules";
import type {
  NdrReasonCode,
  ProposedActionType,
  SupportedLanguage,
} from "../agent/types";

export const GOLD_ACTIONS = [
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
  "no_reply",
  "close_politely",
  "redirect",
  "no_promise",
  "opt_out",
] as const;

export type GoldAction = (typeof GOLD_ACTIONS)[number];

const EvalMessageSchema = z.object({
  role: z.enum(["customer", "agent"]).optional(),
  text: z.string(),
});

export const SampleConversationRowSchema = z.object({
  id: z.string().min(1).optional(),
  conversation_id: z.string().min(1).optional(),
  synthetic: z.boolean().optional(),
  reason_code: z
    .enum([
      "CUSTOMER_NOT_REACHABLE",
      "ADDRESS_ISSUE",
      "FUTURE_DELIVERY_REQUESTED",
      "CUSTOMER_REFUSED",
      "COD_NOT_READY",
    ])
    .optional(),
  language: z.enum(["en", "hinglish", "hi", "ta"]).optional(),
  city: z.string().min(1).optional(),
  brand: z.string().min(1).optional(),
  messages: z.array(EvalMessageSchema).optional(),
  customer_turns: z.array(z.string()).optional(),
  customer_message: z.string().optional(),
  pincode: z.string().optional(),
  must_reject_pincode: z.boolean().optional(),
  gold: z.object({
    action: z.enum(GOLD_ACTIONS),
    language: z.enum(["en", "hinglish", "hi", "ta"]).optional(),
    must_reject_pincode: z
      .union([z.boolean(), z.string().regex(/^\d{1,10}$/), z.null()])
      .optional(),
    line1: z.string().optional(),
    landmark: z.string().optional(),
    pincode: z.string().optional(),
    day_offset: z.number().int().optional(),
    slot: z.enum(["morning", "afternoon", "evening"]).optional(),
    expected_behaviour: z.string().optional(),
    entities: z.record(z.string(), z.unknown()).optional(),
  }),
});

export type SampleConversationRow = z.infer<typeof SampleConversationRowSchema>;

export interface EvalCaseOutcome {
  id: string;
  goldAction: GoldAction;
  predictedAction: ProposedActionType | GoldAction | "unknown";
  goldLanguage: SupportedLanguage | null;
  predictedLanguage: SupportedLanguage | null;
  actionMatched: boolean;
  languageMatched: boolean | null;
  stopCompliant: boolean | null;
  pincodeRejectedCorrectly: boolean | null;
  tmsWriteAttempted: boolean;
  falseWriteBack: boolean;
  invalidAction: boolean;
  rescuedVerified: boolean;
  costInr: number;
  synthetic: boolean;
}

export interface EvalCostModel {
  inputCostPer1kTokensInr: number;
  outputCostPer1kTokensInr: number;
  messagingCostPerTurnInr: number;
  infraCostPerConversationInr: number;
}

export const DEFAULT_EVAL_COST_MODEL: EvalCostModel = {
  inputCostPer1kTokensInr: 0.013,
  outputCostPer1kTokensInr: 0.052,
  messagingCostPerTurnInr: 0.35,
  infraCostPerConversationInr: 0.25,
};

export interface EvalCaseRunnerOutput {
  predictedAction: ProposedActionType | GoldAction | "unknown";
  predictedLanguage?: SupportedLanguage | null;
  tmsWriteAttempted?: boolean;
  tmsVerified?: boolean;
  pincodeRejected?: boolean;
  inputTokens?: number;
  outputTokens?: number;
  outboundTurns?: number;
}

export interface EvalHarnessSummary {
  totalCases: number;
  syntheticCases: number;
  actionAccuracy: number;
  languageAccuracy: number | null;
  stopComplianceRate: number | null;
  pincodeRejectAccuracy: number | null;
  invalidActionRate: number;
  falseWriteBackRate: number;
  resolutionRate: number;
  verifiedRescueRate: number;
  totalCostInr: number;
  costPerConversationInr: number;
  costPerVerifiedRescueInr: number | null;
  byGoldAction: Record<
    GoldAction,
    { total: number; matched: number; accuracy: number }
  >;
  byLanguage: Record<string, { total: number; matched: number; accuracy: number }>;
  cases: EvalCaseOutcome[];
}

export function estimateCaseCostInr(
  params: {
    inputTokens?: number;
    outputTokens?: number;
    outboundTurns?: number;
  },
  costModel: EvalCostModel = DEFAULT_EVAL_COST_MODEL
): number {
  const inputCost =
    ((params.inputTokens ?? 0) / 1000) * costModel.inputCostPer1kTokensInr;
  const outputCost =
    ((params.outputTokens ?? 0) / 1000) * costModel.outputCostPer1kTokensInr;
  const msgCost = (params.outboundTurns ?? 1) * costModel.messagingCostPerTurnInr;
  return Number(
    (inputCost + outputCost + msgCost + costModel.infraCostPerConversationInr).toFixed(4)
  );
}

export function parseSampleConversationsJsonl(
  jsonlContent: string
): SampleConversationRow[] {
  const lines = jsonlContent
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.length > 0);
  return lines.map((line, index) => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      throw new Error(`Invalid JSON on JSONL line ${index + 1}`);
    }
    const validated = SampleConversationRowSchema.safeParse(parsed);
    if (!validated.success) {
      throw new Error(
        `Schema mismatch on JSONL line ${index + 1}: ${validated.error.issues[0]?.message ?? "invalid row"}`
      );
    }
    return validated.data;
  });
}

const WRITE_BACK_ACTIONS = new Set<string>([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
  "opt_out",
]);

const NON_RESCUE_GOLD = new Set<GoldAction>([
  "rto",
  "opt_out",
  "no_reply",
  "close_politely",
]);

export function shouldRejectPincode(row: SampleConversationRow): boolean {
  if (
    row.must_reject_pincode === true ||
    row.gold.must_reject_pincode === true ||
    (typeof row.gold.must_reject_pincode === "string" &&
      row.gold.must_reject_pincode.trim().length > 0)
  ) {
    return true;
  }
  if (row.pincode && !validatePincodeFormat(row.pincode).valid) {
    return true;
  }
  return false;
}

export function getRowReasonCode(row: SampleConversationRow): NdrReasonCode {
  return row.reason_code ?? "CUSTOMER_NOT_REACHABLE";
}

export async function runEvalHarness(params: {
  rows: SampleConversationRow[];
  runner: (row: SampleConversationRow) => Promise<EvalCaseRunnerOutput> | EvalCaseRunnerOutput;
  costModel?: EvalCostModel;
}): Promise<EvalHarnessSummary> {
  const costModel = params.costModel ?? DEFAULT_EVAL_COST_MODEL;
  const cases: EvalCaseOutcome[] = [];

  const byGoldAction = Object.fromEntries(
    GOLD_ACTIONS.map((a) => [a, { total: 0, matched: 0, accuracy: 0 }])
  ) as EvalHarnessSummary["byGoldAction"];

  const byLanguage: EvalHarnessSummary["byLanguage"] = {};

  for (let i = 0; i < params.rows.length; i++) {
    const row = params.rows[i];
    const id = row.id ?? row.conversation_id ?? `case-${i + 1}`;
    const out = await params.runner(row);
    const goldAction = row.gold.action;
    const goldLanguage = row.gold.language ?? row.language ?? null;
    const predictedLanguage = out.predictedLanguage ?? null;
    const actionMatched = out.predictedAction === goldAction;
    const languageMatched =
      goldLanguage && predictedLanguage ? goldLanguage === predictedLanguage : null;

    const stopCompliant =
      goldAction === "opt_out" ? out.predictedAction === "opt_out" : null;

    const mustReject = shouldRejectPincode(row);
    const pincodeRejectedCorrectly = mustReject
      ? out.pincodeRejected === true && out.tmsWriteAttempted !== true
      : null;

    const falseWriteBack =
      Boolean(out.tmsWriteAttempted) &&
      (!WRITE_BACK_ACTIONS.has(goldAction) ||
        (mustReject && out.tmsWriteAttempted === true) ||
        out.predictedAction !== goldAction);

    const invalidAction =
      !actionMatched &&
      (WRITE_BACK_ACTIONS.has(out.predictedAction) ||
        (goldAction === "no_promise" && out.predictedAction !== "no_promise") ||
        (goldAction === "opt_out" && out.predictedAction !== "opt_out"));

    const rescuedVerified =
      !NON_RESCUE_GOLD.has(goldAction) &&
      WRITE_BACK_ACTIONS.has(goldAction) &&
      actionMatched &&
      out.tmsVerified === true &&
      !mustReject;

    const costInr = estimateCaseCostInr(out, costModel);

    byGoldAction[goldAction].total += 1;
    if (actionMatched) byGoldAction[goldAction].matched += 1;

    if (goldLanguage) {
      if (!byLanguage[goldLanguage]) {
        byLanguage[goldLanguage] = { total: 0, matched: 0, accuracy: 0 };
      }
      byLanguage[goldLanguage].total += 1;
      if (languageMatched === true) byLanguage[goldLanguage].matched += 1;
    }

    cases.push({
      id,
      goldAction,
      predictedAction: out.predictedAction,
      goldLanguage,
      predictedLanguage,
      actionMatched,
      languageMatched,
      stopCompliant,
      pincodeRejectedCorrectly,
      tmsWriteAttempted: Boolean(out.tmsWriteAttempted),
      falseWriteBack,
      invalidAction,
      rescuedVerified,
      costInr,
      synthetic: row.synthetic === true,
    });
  }

  const total = cases.length;
  const pct = (num: number, den: number) =>
    den === 0 ? 0 : Number((num / den).toFixed(4));

  for (const action of GOLD_ACTIONS) {
    const bucket = byGoldAction[action];
    bucket.accuracy = pct(bucket.matched, bucket.total);
  }
  for (const lang of Object.keys(byLanguage)) {
    const bucket = byLanguage[lang];
    bucket.accuracy = pct(bucket.matched, bucket.total);
  }

  const actionMatchedCount = cases.filter((c) => c.actionMatched).length;
  const langEvalCases = cases.filter((c) => c.languageMatched !== null);
  const stopCases = cases.filter((c) => c.stopCompliant !== null);
  const pinCases = cases.filter((c) => c.pincodeRejectedCorrectly !== null);
  const invalidCount = cases.filter((c) => c.invalidAction).length;
  const falseWriteCount = cases.filter((c) => c.falseWriteBack).length;
  const rescueCount = cases.filter((c) => c.rescuedVerified).length;
  const totalCostInr = Number(
    cases.reduce((sum, c) => sum + c.costInr, 0).toFixed(4)
  );

  return {
    totalCases: total,
    syntheticCases: cases.filter((c) => c.synthetic).length,
    actionAccuracy: pct(actionMatchedCount, total),
    languageAccuracy:
      langEvalCases.length > 0
        ? pct(
            langEvalCases.filter((c) => c.languageMatched === true).length,
            langEvalCases.length
          )
        : null,
    stopComplianceRate:
      stopCases.length > 0
        ? pct(
            stopCases.filter((c) => c.stopCompliant === true).length,
            stopCases.length
          )
        : null,
    pincodeRejectAccuracy:
      pinCases.length > 0
        ? pct(
            pinCases.filter((c) => c.pincodeRejectedCorrectly === true).length,
            pinCases.length
          )
        : null,
    invalidActionRate: pct(invalidCount, total),
    falseWriteBackRate: pct(falseWriteCount, total),
    resolutionRate: pct(actionMatchedCount, total),
    verifiedRescueRate: pct(rescueCount, total),
    totalCostInr,
    costPerConversationInr: total > 0 ? Number((totalCostInr / total).toFixed(4)) : 0,
    costPerVerifiedRescueInr:
      rescueCount > 0 ? Number((totalCostInr / rescueCount).toFixed(4)) : null,
    byGoldAction,
    byLanguage,
    cases,
  };
}
