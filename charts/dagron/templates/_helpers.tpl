{{- define "dagron.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dagron.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s" (include "dagron.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "dagron.labels" -}}
app.kubernetes.io/name: {{ include "dagron.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{/*
Resolve an image reference against an optional `global.imageRegistry` — the
one lever that relocates every image to a private mirror for an air-gapped
install. When set, it REPLACES the registry host
of an image that already carries one (ghcr.io/…, host:port/…) and is PREPENDED
to a bare image (mancube/…, alpine:3.21). Unset ⇒ the registry is left as
given. Per-image values still win when overridden.
With "tag" true, which only the call sites of images dagron publishes pass
(the engine, dagron-api, dagron-ci, the operator, gitops), an image named with
no tag (and no digest) takes `global.imageTag`, or else this chart's
appVersion: a chart that vendors this one sets the one value for every such
image (dagron.imageTagged). Any other image (postgres, a task image, a user's
own) is used as given, tagged or not.
Usage: {{ include "dagron.image" (dict "image" $.Values.engine.image "tag" true "root" $) }}
*/}}
{{- define "dagron.imageTagged" -}}
{{- $image := toString (default "" .image) -}}
{{- if and .tag $image (not (contains "@" $image)) (not (contains ":" (splitList "/" $image | last))) -}}
{{- $tag := "" -}}
{{- with .root.Values.global -}}{{- $tag = toString (default "" .imageTag) -}}{{- end -}}
{{- $image = printf "%s:%s" $image (default .root.Chart.AppVersion $tag) -}}
{{- end -}}
{{- $image -}}
{{- end -}}

{{- define "dagron.image" -}}
{{- $image := include "dagron.imageTagged" . -}}
{{- $registry := "" -}}
{{- with .root.Values.global -}}{{- $registry = default "" .imageRegistry -}}{{- end -}}
{{- if $registry -}}
{{- $first := splitList "/" $image | first -}}
{{- if and (contains "/" $image) (or (contains "." $first) (contains ":" $first) (eq $first "localhost")) -}}
{{- printf "%s/%s" $registry (splitList "/" $image | rest | join "/") -}}
{{- else -}}
{{- printf "%s/%s" $registry $image -}}
{{- end -}}
{{- else -}}
{{- $image -}}
{{- end -}}
{{- end -}}

{{/*
OpenShift: "true" when pods leave their uid and fsGroup to the
platform, else empty. `global.openshift` is auto (the cluster serves
security.openshift.io/v1), true or false; values.yaml says why.
Usage: {{ if include "dagron.openshift" $ }}
*/}}
{{- define "dagron.openshift" -}}
{{- $mode := "auto" -}}
{{- with .Values.global -}}
{{- if and (hasKey . "openshift") (ne (toString .openshift) "") -}}
{{- $mode = toString .openshift -}}
{{- end -}}
{{- end -}}
{{- if not (has $mode (list "auto" "true" "false")) -}}
{{- fail (printf "global.openshift: %q is none of auto, true, false" $mode) -}}
{{- end -}}
{{- if or (eq $mode "true") (and (eq $mode "auto") ($.Capabilities.APIVersions.Has "security.openshift.io/v1")) -}}
true
{{- end -}}
{{- end -}}

{{/*
A pod's securityContext: not root, the runtime's seccomp profile, and the
image's user `uid` (with `fsGroup` the same, when asked, and `gid` as its
group, when given), save on OpenShift, whose restricted SCCs give each pod its
own uid and fsGroup and refuse one that names another (dagron.openshift).
Usage: {{ include "dagron.podSecurityContext" (dict "root" $ "uid" 65532 "fsGroup" true) | nindent 8 }}
*/}}
{{- define "dagron.podSecurityContext" -}}
runAsNonRoot: true
{{- if not (include "dagron.openshift" .root) }}
runAsUser: {{ .uid }}
{{- with .gid }}
runAsGroup: {{ . }}
{{- end }}
{{- if .fsGroup }}
fsGroup: {{ .uid }}
{{- end }}
{{- end }}
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/*
DATABASE_URL: the in-chart Postgres service when enabled, else the external URL.
Fails the render if neither is configured, so a misconfigured install errors at
`helm template` time rather than crash-looping in the cluster.
*/}}
{{- define "dagron.databaseUrl" -}}
{{- if .Values.postgres.enabled -}}
{{- /* urlquery-encode credentials so @ : etc. in them don't break URI parsing. */ -}}
postgres://{{ .Values.postgres.user | urlquery }}:{{ .Values.postgres.password | urlquery }}@{{ include "dagron.fullname" . }}-postgres.{{ .Release.Namespace }}.svc:5432/{{ .Values.postgres.database | urlquery }}
{{- else if .Values.externalDatabaseUrl -}}
{{ .Values.externalDatabaseUrl }}
{{- else -}}
{{- fail "Set postgres.enabled=true, provide externalDatabaseUrl, or set externalDatabaseSecret.name" -}}
{{- end -}}
{{- end -}}

{{/*
Whether the chart manages the DB Secret itself. False when the operator points
DATABASE_URL at a pre-existing Secret (externalDatabaseSecret.name) — that keeps
the connection string (and its password) out of values files and `helm history`.
*/}}
{{- define "dagron.manageDbSecret" -}}
{{- if and (not .Values.postgres.enabled) .Values.externalDatabaseSecret.name -}}
false
{{- else -}}
true
{{- end -}}
{{- end -}}

{{/*
Name of the Secret the engine reads DATABASE_URL from: the externally-created one
when configured, otherwise the chart-managed `<fullname>-db`.
*/}}
{{- define "dagron.dbSecretName" -}}
{{- if eq (include "dagron.manageDbSecret" .) "false" -}}
{{ .Values.externalDatabaseSecret.name }}
{{- else -}}
{{ include "dagron.fullname" . }}-db
{{- end -}}
{{- end -}}

{{/*
Key within the DB Secret that holds the connection string.
*/}}
{{- define "dagron.dbSecretKey" -}}
{{- if eq (include "dagron.manageDbSecret" .) "false" -}}
{{ .Values.externalDatabaseSecret.key | default "DATABASE_URL" }}
{{- else -}}
DATABASE_URL
{{- end -}}
{{- end -}}

{{/*
Whether the chart manages the UI Secret (DAGRON_JWT_SECRET + admin password).
False when dagronApi.existingSecret.name points at a pre-created Secret — keeps
the JWT signing key and admin password out of values files / helm history.
*/}}
{{- define "dagron.manageUiSecret" -}}
{{- if .Values.dagronApi.existingSecret.name -}}
false
{{- else -}}
true
{{- end -}}
{{- end -}}

{{/*
Name of the UI Secret dagron-api reads DAGRON_JWT_SECRET (+ admin password)
from: the external one when set, else the chart-managed `<fullname>-ui`.
*/}}
{{- define "dagron.uiSecretName" -}}
{{- if eq (include "dagron.manageUiSecret" .) "false" -}}
{{ .Values.dagronApi.existingSecret.name }}
{{- else -}}
{{ include "dagron.fullname" . }}-ui
{{- end -}}
{{- end -}}

{{/*
Environment-secrets key (DAGRON_ENV_SECRET_KEY): whether the feature is on —
an inline key or an external Secret is configured. Off = the Environments UI
still manages variables; storing secret values answers 503.
*/}}
{{- define "dagron.envSecretsEnabled" -}}
{{- if or .Values.envSecrets.key .Values.envSecrets.existingSecret.name -}}
true
{{- else -}}
false
{{- end -}}
{{- end -}}

{{/*
Name of the Secret holding the environment-secrets key: the external one when
set, else the chart-managed `<fullname>-env-key`.
*/}}
{{- define "dagron.envSecretName" -}}
{{- if .Values.envSecrets.existingSecret.name -}}
{{ .Values.envSecrets.existingSecret.name }}
{{- else -}}
{{ include "dagron.fullname" . }}-env-key
{{- end -}}
{{- end -}}

{{/*
Env var / Secret key name for the environment-secrets key.
*/}}
{{- define "dagron.envSecretKeyName" -}}
{{ .Values.envSecrets.keyName | default "DAGRON_ENV_SECRET_KEY" }}
{{- end -}}

{{/*
The licence (`global.licence`, values.yaml says what it is): the Secret
that holds the token, the one named in `secretName` or, where the token is
given in `token`, the chart's own (templates/licence-secret.yaml).
*/}}
{{- define "dagron.licence" -}}
{{- $l := dict -}}
{{- with .Values.global }}{{ with .licence }}{{ $l = . }}{{ end }}{{ end -}}
{{- toYaml $l -}}
{{- end -}}

{{- define "dagron.licenceSecretName" -}}
{{- $l := include "dagron.licence" . | fromYaml -}}
{{- if $l.secretName -}}
{{- $l.secretName -}}
{{- else -}}
{{- printf "%s-licence" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
The licence's env, for a container that reads it, or nothing where no licence
is given. A chart that vendors this one and gives the licence to a component
of its own keeps a copy of this and dagron.licenceSecretName in its own
helpers: change them together. One value for every component: what the
control plane would refuse at start fails the render, and a licence variable also set in the
component's own extraEnv fails it too, as two answers to one question.
`required` is whether the component reads DAGRON_CLOUD_LICENSE_REQUIRED
(dagron-api does, to report it; dagron-ci does not).
Usage: {{ include "dagron.licenceEnv" (dict "root" $ "required" false "extraEnv" $ci.extraEnv "where" "ci.extraEnv") }}
*/}}
{{- define "dagron.licenceEnv" -}}
{{- $l := include "dagron.licence" .root | fromYaml -}}
{{- $where := .where -}}
{{- if and $l.secretName $l.token -}}
{{- fail "global.licence names a Secret (secretName) and gives a token (token): keep one" -}}
{{- end -}}
{{- if or $l.secretName $l.token -}}
{{- if not $l.publicKey -}}
{{- fail "global.licence: a licence is given and no publicKey: every component that reads it checks it against that key, and the control plane does not start without it" -}}
{{- end -}}
{{- range .extraEnv -}}
{{- if has (toString .name) (list "DAGRON_CLOUD_LICENSE" "DAGRON_CLOUD_LICENSE_FILE" "DAGRON_CLOUD_LICENSE_PUBLIC_KEY" "DAGRON_CLOUD_LICENSE_REQUIRED") -}}
{{- fail (printf "%s sets %s, and global.licence gives the licence too: keep one" $where .name) -}}
{{- end -}}
{{- end }}
- name: DAGRON_CLOUD_LICENSE
  valueFrom:
    secretKeyRef:
      name: {{ include "dagron.licenceSecretName" .root | quote }}
      key: {{ if $l.secretName }}{{ $l.key | default "token" | quote }}{{ else }}"token"{{ end }}
- name: DAGRON_CLOUD_LICENSE_PUBLIC_KEY
  value: {{ $l.publicKey | quote }}
{{- if and .required $l.required }}
- name: DAGRON_CLOUD_LICENSE_REQUIRED
  value: "1"
{{- end }}
{{- else if $l.required -}}
{{- fail "global.licence.required is set and no licence is given: name its Secret in global.licence.secretName, or give the token in global.licence.token" -}}
{{- end -}}
{{- end -}}
