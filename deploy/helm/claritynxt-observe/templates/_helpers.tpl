{{- define "observe.name" -}}{{ .Chart.Name }}{{- end -}}
{{- define "observe.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}{{ .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else -}}{{ printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}{{- end -}}
{{- end -}}
{{- define "observe.labels" -}}
app.kubernetes.io/name: {{ include "observe.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}
{{- define "observe.selectorLabels" -}}
app.kubernetes.io/name: {{ include "observe.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
{{- define "observe.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}{{ default (include "observe.fullname" .) .Values.serviceAccount.name }}
{{- else -}}{{ default "default" .Values.serviceAccount.name }}{{- end -}}
{{- end -}}
{{- define "observe.metastoreSecret" -}}{{ default (printf "%s-metastore" (include "observe.fullname" .)) .Values.metastore.existingSecret }}{{- end -}}
{{- define "observe.clusterSecret" -}}{{ default (printf "%s-cluster" (include "observe.fullname" .)) .Values.cluster.existingSecret }}{{- end -}}
