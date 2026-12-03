{{- define "apps.image" -}}
{{- with .root.Values.image.registry }}{{ . }}/{{ end }}stream-aml/{{ .name }}:{{ .root.Values.image.tag }}
{{- end -}}
{{- define "apps.env" -}}
- {name: AML_KAFKA_BROKERS, value: {{ .Values.bootstrap | quote }}}
- {name: AML_SCHEMA_REGISTRY, value: {{ .Values.registry | quote }}}
- {name: AML_METRICS_ADDR, value: {{ .Values.metricsAddr | quote }}}
{{- end -}}
{{- define "apps.dbenv" -}}
- {name: AML_DB_HOST, value: {{ .Values.db.host | quote }}}
- {name: AML_DB_PORT, value: {{ .Values.db.port | quote }}}
- {name: AML_DB_NAME, value: {{ .Values.db.name | quote }}}
- name: AML_SERVICE_DB_PASSWORD
  valueFrom: {secretKeyRef: {name: {{ .Values.db.secret }}, key: aml_service}}
{{- end -}}
{{- define "apps.placement" -}}
enableServiceLinks: false
{{- with .Values.nodeSelector }}
nodeSelector: {{ toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations: {{ toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
