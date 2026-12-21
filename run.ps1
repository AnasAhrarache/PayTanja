# PayTanja — script unique pour Windows PowerShell. Équivalent bash : run.sh
#   .\run.ps1 up          installe et démarre tout (une commande)
#   .\run.ps1 demo        démarre ce qui manque, ouvre le tableau de bord, affiche les étapes
#   .\run.ps1 help        liste des commandes
# Fonctionne dans un dossier dont le chemin contient des espaces (ex. "Master SITBD").
param([Parameter(Position = 0)][string]$Commande = "help",
      [Parameter(Position = 1)][string]$Arg1 = "",
      [Parameter(Position = 2)][string]$Arg2 = "")
$ErrorActionPreference = "Stop"
Set-Location -LiteralPath $PSScriptRoot

# Windows PowerShell 5.1 : si la sortie est redirigée (*> fichier), chaque ligne écrite par docker
# sur stderr (simple progression) devient une erreur ; avec "Stop", le script s'arrêterait.
# On juge donc la réussite au code de sortie uniquement.
function Invoke-Dc {
    $ErrorActionPreference = "Continue"
    docker compose @args
    if ($LASTEXITCODE -ne 0) { throw "docker compose $args a échoué (code $LASTEXITCODE)" }
}

function Initialize-Env {
    if (-not (Test-Path -LiteralPath ".env")) {
        $octets = New-Object byte[] 32
        [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($octets)
        $cle = -join ($octets | ForEach-Object { $_.ToString("x2") })
        (Get-Content -LiteralPath ".env.example") -replace "remplacer_par_une_cle_aleatoire_de_64_hex", $cle |
            Set-Content -LiteralPath ".env" -Encoding ascii
        Write-Host ".env créé avec une clé de pseudonymisation aléatoire (non commitée)."
    }
}

function Get-Hier { (Get-Date).ToUniversalTime().AddDays(-1).ToString("yyyy-MM-dd") }
function Get-Aujourdhui { (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd") }

switch ($Commande) {
    "up" {
        Initialize-Env
        Invoke-Dc --profile kafka --profile cassandra --profile streaming --profile generateur --profile outils --profile dashboard build
        Invoke-Dc --profile kafka --profile cassandra up -d
        Invoke-Dc run --rm -T outils spark-submit batch/bootstrap_historique.py --jours 3 --tx-par-seconde 0.5
        Invoke-Dc --profile streaming --profile generateur --profile dashboard up -d
        Write-Host "PayTanja démarré. Tableau de bord : http://localhost:8501 — Spark UI : http://localhost:4040"
    }
    "demo" {
        docker info --format "{{.ServerVersion}}" 2>$null | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Docker ne répond pas : démarrer Docker Desktop, puis relancer .\run.ps1 demo" }
        if (-not (docker volume ls -q -f "name=^paytanja_lakehouse$")) { & $PSCommandPath up }   # première fois
        else {
            Initialize-Env
            Invoke-Dc --profile kafka --profile cassandra up -d
            Invoke-Dc --profile streaming --profile generateur --profile dashboard up -d
        }
        Invoke-Dc --profile batch up -d airflow
        Write-Host "Attente du tableau de bord..."
        $pret = $false
        for ($i = 0; $i -lt 60 -and -not $pret; $i++) {
            try { $pret = (Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 http://localhost:8501/_stcore/health).StatusCode -eq 200 }
            catch { Start-Sleep -Seconds 2 }
        }
        if (-not $pret) { throw "Le tableau de bord ne répond pas : docker logs dashboard" }
        Start-Process http://localhost:8501
        Write-Host @"

PayTanja est prêt. Tableau de bord : http://localhost:8501 — Airflow : http://localhost:8080
Laisser tourner 2 à 3 minutes avant de commencer (les courbes se remplissent).

  1. Page Temps réel : injecter une rafale, un voyage impossible, un montant anormal (alerte en 2 à 5 s)
  2. Cliquer sur la carte de l'alerte : page Enquête (20 dernières transactions, Cassandra)
  3. Panne : .\run.ps1 redemarrage   -> 0 doublon, 0 perte (environ 4 min, parler pendant ce temps)
  4. Batch : .\run.ps1 dag           -> page Indicateurs : DAG, contrôle qualité, Gold (environ 2 min)
  5. Page Qualité de détection : précision, rappel, seuils ; puis page Système : ISR, retard
Script détaillé : docs/DEMO.md
"@
    }
    "bootstrap" { $j = if ($Arg1) { $Arg1 } else { "3" }; Invoke-Dc run --rm -T outils spark-submit batch/bootstrap_historique.py --jours $j --tx-par-seconde 0.5 }
    "fraudes" {
        $t = if ($Arg1) { $Arg1 } else { "tous" }
        if ($Arg2) { Invoke-Dc run --rm -T client python generateur/injecter.py --type $t --carte $Arg2 }
        else { Invoke-Dc run --rm -T client python generateur/injecter.py --type $t }
    }
    "alertes" { docker exec -it kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic alertes }
    "cassandra" { $c = if ($Arg1) { $Arg1 } else { "C0042" }; Invoke-Dc run --rm -T client python cassandra/derniers_paiements.py $c --hote cassandra-1 }
    "latence" { $d = if ($Arg1) { $Arg1 } else { "120" }; Invoke-Dc run --rm -T client python evaluation/latence.py --duree $d --sortie docs/resultats/latence_spark.json }
    "batch" { Invoke-Dc --profile batch up -d airflow; Write-Host "Airflow : http://localhost:8080" }
    "dag" { $d = if ($Arg1) { $Arg1 } else { Get-Aujourdhui }; docker exec airflow airflow dags test paytanja_quotidien $d }
    "test-dag" { $d = if ($Arg1) { $Arg1 } else { Get-Hier }; bash scripts/test_dag.sh $d }
    # evaluer [jour] [instant UTC de début, ex. "2026-12-21 16:00:00"]
    "evaluer" { if ($Arg2) { Invoke-Dc run --rm -T outils spark-submit evaluation/precision_rappel.py --depuis $Arg1 --a-partir-de $Arg2 } elseif ($Arg1) { Invoke-Dc run --rm -T outils spark-submit evaluation/precision_rappel.py --depuis $Arg1 } else { Invoke-Dc run --rm -T outils spark-submit evaluation/precision_rappel.py } }
    "mllib" { Invoke-Dc run --rm -T outils spark-submit evaluation/mllib_score.py }
    "redemarrage" { bash scripts/test_redemarrage.sh }
    "doublons" { Invoke-Dc run --rm -T outils python scripts/verifier_doublons.py }
    "tests" { Invoke-Dc run --rm -T outils python -m pytest -q tests/ }
    "flink" { bash flink/lancer_flink.sh }
    "stats" { docker stats --no-stream --format "table {{.Name}}`t{{.CPUPerc}}`t{{.MemUsage}}`t{{.MemPerc}}" | Tee-Object -FilePath docs/resultats/memoire.txt }
    "stop-streaming" { Invoke-Dc stop spark-streaming generateur }
    "start-streaming" { Invoke-Dc --profile streaming --profile generateur up -d }
    "rapport" {
        Invoke-Dc run --rm -T client python rapport/generer_valeurs.py
        docker run --rm -v "${PWD}:/w" -w /w/rapport texlive/texlive:latest-medium latexmk -pdf -interaction=nonstopmode -halt-on-error rapport.tex
    }
    "down" { Invoke-Dc --profile "*" down }
    "nettoyer" { Invoke-Dc --profile "*" down -v; Write-Host "Volumes (lakehouse, checkpoints, airflow) supprimés." }
    default {
        Write-Host @"
Commandes : up | demo | bootstrap [jours] | fraudes [type] [carte] | alertes | cassandra [carte] |
            latence [s] | batch | dag [date] | test-dag [date] | evaluer [depuis] | mllib |
            redemarrage | doublons | tests | flink | stats | stop-streaming | start-streaming |
            rapport | down | nettoyer
"@
    }
}
