"use client";

import { Fragment, type ReactNode } from "react";
import { ForgeLink } from "@/components/ForgeLink";
import { commitUrl, forgeRepo, refUrl, repoUrl } from "@/lib/forge";
import { useForgeKind } from "@/lib/forge-prefs";
import type { RunDetail } from "@/types/dagron";

/// What the run's record says it is for: the repository, the pull request or
/// ref, and the commit, where a CI service submitted it; what it came from, or
/// who asked, where it names no repository.
///
/// The repository, pull request or branch, and commit open on the forge the
/// record names. It is the submitter's word about another system, so each link
/// is built in src/lib/forge.ts from parts that pass a strict shape, only ever
/// to `https://` on the record's own host. Where the host's kind of forge is not
/// known (its name does not say, and nobody here has said), the repository is
/// still linked — its page is the same on every forge — and the rest is text.
export default function TriggerSummary({ trigger }: { trigger: NonNullable<RunDetail["trigger"]> }) {
  const forge = forgeRepo(trigger.forge_host, trigger.repo);
  const { kind } = useForgeKind(forge?.host ?? null);
  const at = forge && kind ? { forge, kind } : null;

  const parts: ReactNode[] = [];
  if (trigger.repo) {
    parts.push(<ForgeLink href={forge ? repoUrl(forge) : null}>{trigger.repo}</ForgeLink>);
  } else if (trigger.source ?? trigger.actor) {
    parts.push(trigger.source ?? `by ${trigger.actor}`);
  }
  const refText = trigger.pr != null ? `#${trigger.pr}` : trigger.ref?.replace(/^refs\/(heads|tags)\//, "");
  if (refText) {
    parts.push(<ForgeLink href={at && refUrl(at.forge, at.kind, trigger.ref, trigger.pr)}>{refText}</ForgeLink>);
  }
  if (trigger.sha) {
    parts.push(<ForgeLink href={at && commitUrl(at.forge, at.kind, trigger.sha)}>{trigger.sha.slice(0, 10)}</ForgeLink>);
  }

  return (
    <span
      className="mono"
      style={{ fontSize: 12, color: "var(--muted)", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis", minWidth: 0 }}
      title={[
        trigger.repo && `${trigger.forge_host ? `${trigger.forge_host}/` : ""}${trigger.repo}`,
        trigger.ref,
        trigger.sha,
        trigger.source && `from ${trigger.source}`,
        trigger.actor && `by ${trigger.actor}`,
        `submitted by ${trigger.principal}`,
      ]
        .filter(Boolean)
        .join("\n")}
    >
      {parts.map((part, i) => (
        <Fragment key={i}>
          {i > 0 && " · "}
          {part}
        </Fragment>
      ))}
    </span>
  );
}
