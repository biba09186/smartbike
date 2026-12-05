"""Outils communs aux jobs Structured Streaming.

Un même job peut s'exécuter de deux façons (principe Kappa : un seul code) :
- en CONTINU : un micro-batch toutes les N secondes, le job ne s'arrête jamais ;
- en BATCH (--once) : trigger availableNow -> traite tout ce qui est disponible
  (en plusieurs micro-batchs si besoin), puis s'arrête. Le checkpoint retient la position :
  le lancement suivant ne traite que les nouveautés (incrémental).
"""
import argparse
import uuid


def add_trigger_args(ap: argparse.ArgumentParser, default_interval: str = "30 seconds") -> None:
    ap.add_argument("--once", action="store_true",
                    help="mode batch : traiter tout ce qui est disponible puis s'arrêter")
    ap.add_argument("--trigger", default=default_interval,
                    help="intervalle des micro-batchs en mode continu")


def with_trigger(writer, args):
    """Applique le bon trigger au DataStreamWriter selon --once."""
    if args.once:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=args.trigger)


def get_run_id(spark, checkpoint: str) -> str:
    """Identifiant stable d'une « vie » de checkpoint, stocké dans <checkpoint>/_run/<id>.

    Sert à l'idempotence des écritures append (txnAppId) : tant que le checkpoint existe,
    un batch rejoué garde le même identifiant (=> Delta ignore la ré-écriture). Si on SUPPRIME
    le checkpoint pour retraiter depuis le début (rejeu Kappa), un nouvel identifiant est créé
    (=> les nouveaux batchs 0, 1, 2... ne sont pas pris pour des doublons des anciens).
    """
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    run_dir = jvm.org.apache.hadoop.fs.Path(f"{checkpoint}/_run")
    fs = run_dir.getFileSystem(conf)
    if fs.exists(run_dir):
        statuses = fs.listStatus(run_dir)
        if len(statuses) > 0:
            return statuses[0].getPath().getName()
    run_id = uuid.uuid4().hex[:12]
    fs.create(jvm.org.apache.hadoop.fs.Path(f"{checkpoint}/_run/{run_id}")).close()
    return run_id


def mode_label(args) -> str:
    return "BATCH (availableNow)" if args.once else f"CONTINU ({args.trigger})"
