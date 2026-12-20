"""Предложения по завершённым заданиям и решения оператора."""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "job_advice",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("job_id", sa.String(36), sa.ForeignKey("jobs.id"), nullable=False, unique=True),
        sa.Column("proposal", sa.JSON, nullable=False),
        sa.Column("decision_choice", sa.String(6)),
        sa.Column("decision_comment", sa.Text),
        sa.Column("decided_at", sa.String),
        sa.CheckConstraint(
            "(decision_choice IS NULL AND decision_comment IS NULL AND decided_at IS NULL) OR "
            "(decision_choice IS NOT NULL AND decision_choice IN ('accept', 'reject') "
            "AND decision_comment IS NOT NULL AND decided_at IS NOT NULL)",
            name="advice_decision_complete",
        ),
    )


def downgrade():
    op.drop_table("job_advice")
