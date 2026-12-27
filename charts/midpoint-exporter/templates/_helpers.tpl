{{- define "midpoint-exporter.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "midpoint-exporter.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "midpoint-exporter.selectorLabels" -}}
app.kubernetes.io/name: {{ include "midpoint-exporter.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "midpoint-exporter.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{ include "midpoint-exporter.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/* "name=value,name=value" from a map, in a stable order */}}
{{- define "midpoint-exporter.pairs" -}}
{{- $pairs := list -}}
{{- range $name := keys . | sortAlpha -}}
{{- $pairs = append $pairs (printf "%s=%s" $name (toString (get $ $name))) -}}
{{- end -}}
{{- join "," $pairs -}}
{{- end -}}


{{/*
One exporter per midPoint. With `instances` empty the release is a single exporter configured by
the top-level values and named as before. Otherwise every entry of `instances` is laid over the
top-level values and gets its own Deployment, Service, ServiceMonitor and NetworkPolicy.

Call: include "midpoint-exporter.each" (dict "root" . "template" "<name of a template>").
The named template gets (dict "root" <chart root> "cfg" <merged values> "instanceName" <name or "">).
*/}}
{{- define "midpoint-exporter.each" -}}
{{- $root := .root -}}
{{- $template := .template -}}
{{- $seen := dict -}}
{{- range $entry := ($root.Values.instances | default (list (dict))) }}
{{- $name := "" -}}
{{- if $root.Values.instances -}}
{{- $name = required "instances[].name is required: it becomes part of the resource names" $entry.name | toString -}}
{{- if hasKey $seen $name -}}{{- fail (printf "instances: the name %q is used twice" $name) -}}{{- end -}}
{{- $_ := set $seen $name true -}}
{{- end -}}
{{- $cfg := mergeOverwrite (deepCopy (omit $root.Values "instances")) (deepCopy (omit $entry "name")) }}
{{ include $template (dict "root" $root "cfg" $cfg "instanceName" $name) }}
{{- end }}
{{- end -}}

{{- define "midpoint-exporter.instance.fullname" -}}
{{- $base := include "midpoint-exporter.fullname" .root -}}
{{- if .instanceName -}}
{{- printf "%s-%s" $base .instanceName | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $base -}}
{{- end -}}
{{- end -}}

{{- define "midpoint-exporter.instance.selectorLabels" -}}
{{ include "midpoint-exporter.selectorLabels" .root }}
{{- if .instanceName }}
app.kubernetes.io/component: {{ .instanceName | quote }}
{{- end }}
{{- end -}}

{{- define "midpoint-exporter.instance.labels" -}}
{{ include "midpoint-exporter.labels" .root }}
{{- if .instanceName }}
app.kubernetes.io/component: {{ .instanceName | quote }}
{{- end }}
{{- end -}}

{{/*
The labels that tell one midPoint from another, the same whether the series are scraped or pushed:
`labels` of the values, `job` and `instance`. As YAML; read it with fromYaml.
*/}}
{{- define "midpoint-exporter.seriesLabels" -}}
{{- $labels := dict -}}
{{- range $name, $value := (.cfg.labels | default dict) -}}
{{- $_ := set $labels $name (toString $value) -}}
{{- end -}}
{{- if .cfg.job -}}
{{- $_ := set $labels "job" (toString .cfg.job) -}}
{{- end -}}
{{- $url := required "midpoint.url is required" .cfg.midpoint.url -}}
{{- $_ := set $labels "instance" (.cfg.instance | default (urlParse $url).host | toString) -}}
{{- toYaml $labels -}}
{{- end -}}
