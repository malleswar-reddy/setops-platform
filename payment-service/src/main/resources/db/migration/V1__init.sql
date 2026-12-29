create table payment.payments (
  transaction_id varchar(64) primary key, platform varchar(16) not null,
  amount numeric(19,2) not null, settled_amount numeric(19,2) not null,
  currency char(3) not null, reason varchar(40));
create table payment.outbox (
  event_id varchar(80) primary key, payload text not null,
  created_at timestamptz not null default now(), sent_at timestamptz);
