-- Renames the two benchmark databases. Run connected to another database, with no open connections to them.
ALTER DATABASE inmet_br_rigido RENAME TO inmet_br_rigid;
ALTER DATABASE inmet_br_ajustado RENAME TO inmet_br_tuned;
