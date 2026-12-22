from dataclasses import dataclass
from typing import Optional


@dataclass
class EtlSetting:
    id: int
    workflow_key: str
    workflow_settings: dict


class DdsEtlSettingsRepository:
    def get_setting(self, conn, workflow_key: str) -> Optional[EtlSetting]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, workflow_key, workflow_settings
                  FROM dds.srv_wf_settings
                 WHERE workflow_key = %(wf_key)s;
                """,
                {"wf_key": workflow_key}
            )
            row = cur.fetchone()
            if row is None:
                return None
            return EtlSetting(id=row[0], workflow_key=row[1], workflow_settings=row[2])

    def save_setting(self, conn, workflow_key: str, workflow_settings: str) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%(wf_key)s, %(wf_settings)s)
                ON CONFLICT (workflow_key) DO UPDATE
                SET workflow_settings = EXCLUDED.workflow_settings;
                """,
                {"wf_key": workflow_key, "wf_settings": workflow_settings}
            )