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
