{{- define "sluice.name" -}}sluice{{- end -}}

{{- define "sluice.fullname" -}}{{ .Release.Name }}{{- end -}}

{{- define "sluice.labels" -}}
app.kubernetes.io/name: {{ include "sluice.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: sluice-{{ .Chart.Version }}
{{- end -}}
