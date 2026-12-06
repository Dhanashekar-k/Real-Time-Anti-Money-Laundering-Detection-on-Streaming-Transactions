{{- define "review.image" -}}
{{- with .root.Values.image.registry }}{{ . }}/{{ end }}stream-aml/{{ .name }}:{{ .root.Values.image.tag }}
{{- end -}}
{{- define "review.placement" -}}
enableServiceLinks: false
{{- with .Values.nodeSelector }}
nodeSelector: {{ toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations: {{ toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
