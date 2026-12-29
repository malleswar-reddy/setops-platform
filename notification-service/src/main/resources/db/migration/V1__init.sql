create table notify.notifications (
  event_id varchar(80) primary key, type varchar(40) not null, transaction_id varchar(64) not null);
