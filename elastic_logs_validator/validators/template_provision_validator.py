from dataclasses import dataclass, field
import fnmatch

@dataclass(frozen=True)
class IndexTemplateInfo:
    name: str
    index_patterns: list[str]


@dataclass(frozen=True)
class TemplateProvisioningResult:
    template_name: str
    index_patterns: list[str]
    matched_streams: list[str]

    @property
    def is_provisioned(self) -> bool:
        return bool(self.matched_streams)


@dataclass
class TemplateProvisioningReport:
    active: list[TemplateProvisioningResult] = field(default_factory=list)
    unprovisioned: list[TemplateProvisioningResult] = field(default_factory=list)

    @property
    def has_warnings(self) -> bool:
        return bool(self.unprovisioned)
    
class TemplateProvisioningValidator:
    """
    Evaluates whether provisioned data-stream index templates have at least one
    materialized data stream in Elasticsearch.

    Current Limitation (Template Name vs. Stream Name Coupling):
    -----------------------------------------------------------
    Templates are currently queried via `GET /_index_template/{name}` using the
    configured stream patterns from `config.streams`. Because Elasticsearch's
    `name` filter matches the *index template's metadata name* rather than its
    `index_patterns` array, this works only when template names follow the same
    wildcard structure as the configured stream patterns (e.g., wildcard config
    `*-dev-v1` matching template `atv-api-dev-v1`).

    Known Edge Case:
    If `config.streams` specifies full, concrete data stream names that differ
    from the template name (e.g., stream `audit-atv-api-dev-v1` vs. template
    `atv-api-dev-v1`), `get_index_template(name=...)` will return 404 and skip
    the template.

    Future Resolution:
    If full concrete stream names need to be supported, fetch all composable
    templates via `get_index_template()` (no `name` filter), exclude built-in
    system templates (`.monitoring-*`, `logs-*`, `metrics-*`, `_meta.managed`),
    and match `config.streams` directly against `index_template.index_patterns`.
    """

    def validate(
        self,
        templates: list[IndexTemplateInfo],
        existing_streams: list[str],
    ) -> TemplateProvisioningReport:
        report = TemplateProvisioningReport()

        for tpl in sorted(templates, key=lambda t: t.name):
            matched = sorted(
                stream
                for stream in existing_streams
                if any(fnmatch.fnmatchcase(stream, pat) for pat in tpl.index_patterns)
            )
            entry = TemplateProvisioningResult(
                template_name=tpl.name,
                index_patterns=tpl.index_patterns,
                matched_streams=matched,
            )
            if matched:
                report.active.append(entry)
            else:
                report.unprovisioned.append(entry)

        return report