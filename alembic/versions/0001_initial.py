"""initial schema: payments and outbox

Revision ID: 0001_initial
Revises:
Create Date: 2026-07-19
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    payment_status = postgresql.ENUM(
        "pending", "succeeded", "failed", name="payment_status"
    )
    currency = postgresql.ENUM("RUB", "USD", "EUR", name="currency")
    outbox_status = postgresql.ENUM("pending", "published", name="outbox_status")

    bind = op.get_bind()
    payment_status.create(bind, checkfirst=True)
    currency.create(bind, checkfirst=True)
    outbox_status.create(bind, checkfirst=True)

    op.create_table(
        "payments",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("amount", sa.Numeric(18, 2), nullable=False),
        sa.Column(
            "currency",
            postgresql.ENUM("RUB", "USD", "EUR", name="currency", create_type=False),
            nullable=False,
        ),
        sa.Column("description", sa.String(512), nullable=True),
        sa.Column("metadata", postgresql.JSONB, nullable=False),
        sa.Column(
            "status",
            postgresql.ENUM(
                "pending", "succeeded", "failed",
                name="payment_status", create_type=False,
            ),
            nullable=False,
        ),
        sa.Column("idempotency_key", sa.String(255), nullable=False),
        sa.Column("webhook_url", sa.Text, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_payments_status", "payments", ["status"])
    op.create_index(
        "uq_payments_idempotency_key", "payments", ["idempotency_key"], unique=True
    )

    op.create_table(
        "outbox",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("topic", sa.String(255), nullable=False),
        sa.Column("payload", postgresql.JSONB, nullable=False),
        sa.Column(
            "status",
            postgresql.ENUM(
                "pending", "published", name="outbox_status", create_type=False
            ),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_outbox_pending", "outbox", ["status", "created_at"])


def downgrade() -> None:
    op.drop_index("ix_outbox_pending", table_name="outbox")
    op.drop_table("outbox")
    op.drop_index("uq_payments_idempotency_key", table_name="payments")
    op.drop_index("ix_payments_status", table_name="payments")
    op.drop_table("payments")

    bind = op.get_bind()
    for name in ("outbox_status", "payment_status", "currency"):
        postgresql.ENUM(name=name).drop(bind, checkfirst=True)
