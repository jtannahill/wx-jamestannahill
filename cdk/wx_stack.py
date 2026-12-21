import aws_cdk as cdk
from aws_cdk import (
    Stack, Duration,
    aws_dynamodb as dynamodb,
    aws_lambda as lambda_,
    aws_events as events,
    aws_events_targets as targets,
    aws_apigatewayv2 as apigwv2,
    aws_apigatewayv2_integrations as integrations,
    aws_cloudfront as cloudfront,
    aws_cloudfront_origins as origins,
    aws_certificatemanager as acm,
    aws_iam as iam,
    aws_s3 as s3,
    aws_cloudwatch as cloudwatch,
)
from constructs import Construct

class WxStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs):
        super().__init__(scope, construct_id, **kwargs)

        # --- DynamoDB Tables ---
        self.readings_table = dynamodb.Table(
            self, "WxReadings",
            table_name="wx-readings",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="timestamp", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="ttl",
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        self.stats_table = dynamodb.Table(
            self, "WxDailyStats",
            table_name="wx-daily-stats",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="month_hour", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # Retained unused table from an earlier baseline design. Live baselines
        # live in wx-daily-stats. Kept so a deploy does not delete historical rows.
        self.baselines_table = dynamodb.Table(
            self, "WxBaselines",
            table_name="wx-baselines",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="month", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Nearby stations snapshots (one row per 5-min poll, 30-day TTL) ---
        self.nearby_table = dynamodb.Table(
            self, "WxNearbySnapshots",
            table_name="wx-nearby-snapshots",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="snapshot_at", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="ttl",
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- IAM policy for Secrets Manager ---
        secrets_policy = iam.PolicyStatement(
            actions=["secretsmanager:GetSecretValue"],
            resources=[
                "arn:aws:secretsmanager:us-east-1:216890068001:secret:ambient-weather/*",
                "arn:aws:secretsmanager:us-east-1:216890068001:secret:weatherkit/*",
            ]
        )

        # --- Lambda factory (closure over self) ---
        def make_lambda(fn_id, handler_module, memory=128, timeout=30, extra_env=None, extra_packages=()):
            # The zip holds shared/ and the function's own folder; extra_packages adds other
            # lambdas/ folders it imports (tests/test_lambda_packaging.py checks every function).
            pkg = handler_module.split('.')[0]
            folders = " ".join(["shared", pkg, *extra_packages])
            env = {
                "READINGS_TABLE": self.readings_table.table_name,
                "STATS_TABLE": self.stats_table.table_name,
                **(extra_env or {}),
            }
            fn = lambda_.Function(
                self, fn_id,
                runtime=lambda_.Runtime.PYTHON_3_12,
                architecture=lambda_.Architecture.ARM_64,
                handler=f"{handler_module}.handler",
                code=lambda_.Code.from_asset(
                    "../lambdas",
                    bundling=cdk.BundlingOptions(
                        image=lambda_.Runtime.PYTHON_3_12.bundling_image,
                        command=[
                            "bash", "-c",
                            f"pip install -r {pkg}/requirements.txt "
                            f"-t /asset-output --platform manylinux2014_aarch64 --only-binary=:all: && "
                            f"cp -r {folders} /asset-output/"
                        ]
                    )
                ),
                memory_size=memory,
                timeout=Duration.seconds(timeout),
                environment=env,
            )
            fn.add_to_role_policy(secrets_policy)
            return fn

        def alarm_errors(fn, alarm_id, period_minutes=15):
            cloudwatch.Alarm(
                self, alarm_id,
                metric=fn.metric_errors(
                    period=Duration.minutes(period_minutes),
                    statistic="Sum",
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
            )

        # --- Lambdas ---
        self.poller_fn = make_lambda("WxPoller", "wx_poller.handler", timeout=30)
        self.readings_table.grant_read_write_data(self.poller_fn)
        self.stats_table.grant_read_write_data(self.poller_fn)
        poller_rule = events.Rule(
            self, "WxPollerSchedule",
            schedule=events.Schedule.rate(Duration.minutes(5)),
        )
        poller_rule.add_target(targets.LambdaFunction(self.poller_fn, retry_attempts=2))
        alarm_errors(self.poller_fn, "WxPollerErrors", period_minutes=15)

        self.api_fn = make_lambda("WxApi", "wx_api.handler", memory=256, timeout=29)
        self.readings_table.grant_read_data(self.api_fn)
        self.stats_table.grant_read_data(self.api_fn)
        alarm_errors(self.api_fn, "WxApiErrors", period_minutes=5)

        self.bootstrap_fn = make_lambda("WxBootstrap", "wx_bootstrap.handler",
                                         memory=256, timeout=300)
        self.stats_table.grant_read_write_data(self.bootstrap_fn)

        # --- Alerts DynamoDB table ---
        self.alerts_table = dynamodb.Table(
            self, "WxAlerts",
            table_name="wx-alerts",
            partition_key=dynamodb.Attribute(name="alert_type", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Alerter Lambda ---
        self.alerter_fn = make_lambda(
            "WxAlerter", "wx_alerter.handler",
            timeout=30,
            extra_env={
                "ALERTS_TABLE": self.alerts_table.table_name,
                "ALERT_FROM":   "wx@jamestannahill.com",
                "ALERT_TO":     "james@jamestannahill.com",
            }
        )
        self.readings_table.grant_read_data(self.alerter_fn)
        self.stats_table.grant_read_data(self.alerter_fn)
        self.alerts_table.grant_read_write_data(self.alerter_fn)
        self.alerter_fn.add_to_role_policy(iam.PolicyStatement(
            actions=["ses:SendEmail"],
            resources=["*"],
        ))
        alerter_rule = events.Rule(
            self, "WxAlerterSchedule",
            schedule=events.Schedule.rate(Duration.minutes(15)),
        )
        alerter_rule.add_target(targets.LambdaFunction(self.alerter_fn, retry_attempts=2))
        alarm_errors(self.alerter_fn, "WxAlerterErrors")

        # --- Forecasts DynamoDB table ---
        self.forecasts_table = dynamodb.Table(
            self, "WxForecasts",
            table_name="wx-forecasts",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Forecast accuracy DynamoDB table ---
        self.accuracy_table = dynamodb.Table(
            self, "WxForecastAccuracy",
            table_name="wx-forecast-accuracy",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="evaluated_at", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- UHI seasonal DynamoDB table ---
        self.uhi_seasonal_table = dynamodb.Table(
            self, "WxUhiSeasonal",
            table_name="wx-uhi-seasonal",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="month", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- ML models DynamoDB table ---
        self.ml_models_table = dynamodb.Table(
            self, "WxMlModels",
            table_name="wx-ml-models",
            partition_key=dynamodb.Attribute(name="model_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Forecaster Lambda (memory=512 for the 90-day scan) ---
        self.forecaster_fn = make_lambda(
            "WxForecaster", "wx_forecaster.handler",
            memory=512, timeout=120,
            extra_env={
                "FORECASTS_TABLE": self.forecasts_table.table_name,
                "ACCURACY_TABLE":  self.accuracy_table.table_name,
            },
        )
        self.readings_table.grant_read_data(self.forecaster_fn)
        self.forecasts_table.grant_read_write_data(self.forecaster_fn)
        self.accuracy_table.grant_read_write_data(self.forecaster_fn)
        forecaster_rule = events.Rule(
            self, "WxForecasterSchedule",
            schedule=events.Schedule.rate(Duration.minutes(30)),
        )
        forecaster_rule.add_target(targets.LambdaFunction(self.forecaster_fn, retry_attempts=2))
        alarm_errors(self.forecaster_fn, "WxForecasterErrors", period_minutes=30)

        # --- ML Fitter Lambda (weekly, 900s for 90-day scan + training) ---
        self.ml_fitter_fn = make_lambda(
            "WxMlFitter", "wx_ml_fitter.handler",
            memory=512, timeout=900,
            extra_env={
                "MODELS_TABLE": self.ml_models_table.table_name,
                "NEARBY_TABLE": self.nearby_table.table_name,
            },
        )
        self.readings_table.grant_read_data(self.ml_fitter_fn)
        self.nearby_table.grant_read_data(self.ml_fitter_fn)
        self.ml_models_table.grant_read_write_data(self.ml_fitter_fn)
        ml_fitter_rule = events.Rule(
            self, "WxMlFitterSchedule",
            schedule=events.Schedule.cron(hour="3", minute="0", week_day="SUN"),
        )
        ml_fitter_rule.add_target(targets.LambdaFunction(self.ml_fitter_fn, retry_attempts=2))
        alarm_errors(self.ml_fitter_fn, "WxMlFitterErrors", period_minutes=60)

        # --- S3 archive bucket (long-term readings beyond DynamoDB TTL) ---
        self.archive_bucket = s3.Bucket(
            self, "WxReadingsArchive",
            bucket_name=f"wx-readings-archive-{self.account}",
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            lifecycle_rules=[
                s3.LifecycleRule(transitions=[
                    s3.Transition(storage_class=s3.StorageClass.GLACIER, transition_after=Duration.days(365)),
                ]),
            ],
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        self.archiver_fn = make_lambda(
            "WxArchiver", "wx_archiver.handler",
            memory=256, timeout=300,
            extra_env={"ARCHIVE_BUCKET": self.archive_bucket.bucket_name},
        )
        self.readings_table.grant_read_data(self.archiver_fn)
        self.archive_bucket.grant_write(self.archiver_fn)
        archiver_rule = events.Rule(
            self, "WxArchiverSchedule",
            schedule=events.Schedule.cron(hour="4", minute="30"),
        )
        archiver_rule.add_target(targets.LambdaFunction(self.archiver_fn, retry_attempts=2))
        alarm_errors(self.archiver_fn, "WxArchiverErrors", period_minutes=60)

        # Allow the API Lambda to read forecasts, accuracy, UHI seasonal, and ML models
        self.forecasts_table.grant_read_data(self.api_fn)
        self.accuracy_table.grant_read_data(self.api_fn)
        self.uhi_seasonal_table.grant_read_data(self.api_fn)
        self.ml_models_table.grant_read_data(self.api_fn)

        # Pass table names to the API Lambda
        self.api_fn.add_environment("FORECASTS_TABLE",    self.forecasts_table.table_name)
        self.api_fn.add_environment("ACCURACY_TABLE",     self.accuracy_table.table_name)
        self.api_fn.add_environment("UHI_SEASONAL_TABLE", self.uhi_seasonal_table.table_name)
        self.api_fn.add_environment("MODELS_TABLE",       self.ml_models_table.table_name)

        # Allow the poller to write UHI seasonal data
        self.uhi_seasonal_table.grant_read_write_data(self.poller_fn)
        self.poller_fn.add_environment("UHI_SEASONAL_TABLE", self.uhi_seasonal_table.table_name)

        # Poller writes nearby snapshots; API reads them
        self.nearby_table.grant_read_write_data(self.poller_fn)
        self.poller_fn.add_environment("NEARBY_TABLE", self.nearby_table.table_name)
        # WU nearby refresh cadence (v3/near + per-station calls ≈ 21 WU
        # requests per snapshot; 30 min stays inside the 1,500/day free tier)
        self.poller_fn.add_environment("NEARBY_REFRESH_MINUTES", "30")
        self.nearby_table.grant_read_data(self.api_fn)
        self.api_fn.add_environment("NEARBY_TABLE", self.nearby_table.table_name)

        # --- Daily summaries DynamoDB table ---
        self.daily_summaries_table = dynamodb.Table(
            self, "WxDailySummaries",
            table_name="wx-daily-summaries",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="date", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Station records DynamoDB table ---
        self.station_records_table = dynamodb.Table(
            self, "WxStationRecords",
            table_name="wx-station-records",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="month", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Climate DOY table (NOAA GHCN-Daily per calendar date, 366 rows) ---
        self.climate_doy_table = dynamodb.Table(
            self, "WxClimateDoy",
            table_name="wx-climate-doy",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="doy", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Climate hourly table (ERA5 per DOY×hour, ~8784 rows) ---
        self.climate_hourly_table = dynamodb.Table(
            self, "WxClimateHourly",
            table_name="wx-climate-hourly",
            partition_key=dynamodb.Attribute(name="station_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="doy_hour", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # --- Summarizer Lambda (daily at 05:00 UTC = midnight ET) ---
        self.summarizer_fn = make_lambda(
            "WxSummarizer", "wx_summarizer.handler",
            memory=256, timeout=300,
            extra_env={"SUMMARIES_TABLE": self.daily_summaries_table.table_name},
        )
        self.readings_table.grant_read_data(self.summarizer_fn)
        self.daily_summaries_table.grant_read_write_data(self.summarizer_fn)
        summarizer_rule = events.Rule(
            self, "WxSummarizerSchedule",
            schedule=events.Schedule.cron(hour="5", minute="0"),
        )
        summarizer_rule.add_target(targets.LambdaFunction(self.summarizer_fn, retry_attempts=2))
        alarm_errors(self.summarizer_fn, "WxSummarizerErrors", period_minutes=60)

        # --- Records tracker Lambda (weekly, Sunday 02:00 UTC) ---
        self.records_fn = make_lambda(
            "WxRecordsTracker", "wx_records_tracker.handler",
            memory=256, timeout=300,
            extra_env={"RECORDS_TABLE": self.station_records_table.table_name},
        )
        self.readings_table.grant_read_data(self.records_fn)
        self.station_records_table.grant_read_write_data(self.records_fn)
        records_rule = events.Rule(
            self, "WxRecordsTrackerSchedule",
            schedule=events.Schedule.cron(hour="2", minute="0", week_day="SUN"),
        )
        records_rule.add_target(targets.LambdaFunction(self.records_fn, retry_attempts=2))
        alarm_errors(self.records_fn, "WxRecordsTrackerErrors", period_minutes=60)

        # --- Bootstrap lambda (manual trigger, 900s) ---
        self.climate_bootstrap_fn = make_lambda(
            "WxClimateBootstrap", "wx_climate_bootstrap.handler",
            memory=1024, timeout=900,
            extra_env={
                "CLIMATE_DOY_TABLE":    self.climate_doy_table.table_name,
                "CLIMATE_HOURLY_TABLE": self.climate_hourly_table.table_name,
            },
        )
        self.climate_doy_table.grant_read_write_data(self.climate_bootstrap_fn)
        self.climate_hourly_table.grant_read_write_data(self.climate_bootstrap_fn)

        # --- Updater lambda (nightly 06:00 UTC) ---
        self.climate_updater_fn = make_lambda(
            "WxClimateUpdater", "wx_climate_updater.handler",
            memory=512, timeout=120, extra_packages=("wx_climate_bootstrap",),
            extra_env={
                "CLIMATE_DOY_TABLE":    self.climate_doy_table.table_name,
                "CLIMATE_HOURLY_TABLE": self.climate_hourly_table.table_name,
            },
        )
        self.climate_doy_table.grant_read_write_data(self.climate_updater_fn)
        self.climate_hourly_table.grant_read_write_data(self.climate_updater_fn)
        updater_rule = events.Rule(
            self, "WxClimateUpdaterSchedule",
            schedule=events.Schedule.cron(hour="6", minute="0"),
        )
        updater_rule.add_target(targets.LambdaFunction(self.climate_updater_fn, retry_attempts=2))
        alarm_errors(self.climate_updater_fn, "WxClimateUpdaterErrors", period_minutes=60)
        alarm_errors(self.climate_bootstrap_fn, "WxClimateBootstrapErrors", period_minutes=60)

        # Allow the API Lambda to read summaries and records
        self.daily_summaries_table.grant_read_data(self.api_fn)
        self.station_records_table.grant_read_data(self.api_fn)
        self.api_fn.add_environment("SUMMARIES_TABLE", self.daily_summaries_table.table_name)
        self.api_fn.add_environment("RECORDS_TABLE",   self.station_records_table.table_name)
        self.climate_doy_table.grant_read_data(self.api_fn)
        self.climate_hourly_table.grant_read_data(self.api_fn)
        self.api_fn.add_environment("CLIMATE_DOY_TABLE",    self.climate_doy_table.table_name)
        self.api_fn.add_environment("CLIMATE_HOURLY_TABLE", self.climate_hourly_table.table_name)

        # --- API Gateway HTTP API ---
        http_api = apigwv2.HttpApi(
            self, "WxHttpApi",
            api_name="wx-api",
            cors_preflight=apigwv2.CorsPreflightOptions(
                allow_origins=["*"],
                allow_methods=[apigwv2.CorsHttpMethod.GET],
            ),
        )
        lambda_integration = integrations.HttpLambdaIntegration("WxApiIntegration", self.api_fn)
        http_api.add_routes(path="/current",           methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/health",            methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/history",            methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/rain-events",        methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/daily-summaries",    methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/nearby",             methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/forecast",           methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/records",            methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/climate-context",    methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/alerts",             methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/export",             methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        http_api.add_routes(path="/openapi.json",       methods=[apigwv2.HttpMethod.GET], integration=lambda_integration)
        # OG images are rendered by the Cloudflare Worker, not this API.

        # --- CloudFront in front of API Gateway ---
        api_origin = origins.HttpOrigin(
            f"{http_api.api_id}.execute-api.us-east-1.amazonaws.com",
            protocol_policy=cloudfront.OriginProtocolPolicy.HTTPS_ONLY,
        )
        api_cache_policy = cloudfront.CachePolicy(
            self, "WxApiCachePolicy",
            default_ttl=Duration.minutes(5),
            min_ttl=Duration.seconds(0),
            max_ttl=Duration.minutes(5),
            query_string_behavior=cloudfront.CacheQueryStringBehavior.all(),
            # Required for CloudFront edge compression of JSON responses
            # (the /history payload gzips ~25x). In-place policy update.
            enable_accept_encoding_gzip=True,
            enable_accept_encoding_brotli=True,
        )
        # Custom domain + cert were originally attached manually in the console;
        # codified here so deploys don't strip them.
        api_cert = acm.Certificate.from_certificate_arn(
            self, "WxApiCert",
            "arn:aws:acm:us-east-1:216890068001:certificate/dd33b0b7-ce5b-40d9-b4f1-ce957383ed2b",
        )
        api_headers_policy = cloudfront.ResponseHeadersPolicy(
            self, "WxApiResponseHeaders",
            cors_behavior=cloudfront.ResponseHeadersCorsBehavior(
                access_control_allow_credentials=False,
                access_control_allow_headers=["*"],
                access_control_allow_methods=["GET", "HEAD", "OPTIONS"],
                access_control_allow_origins=["*"],
                origin_override=True,
            ),
            security_headers_behavior=cloudfront.ResponseSecurityHeadersBehavior(
                content_type_options=cloudfront.ResponseHeadersContentTypeOptions(override=True),
                frame_options=cloudfront.ResponseHeadersFrameOptions(
                    frame_option=cloudfront.HeadersFrameOption.DENY,
                    override=True,
                ),
                referrer_policy=cloudfront.ResponseHeadersReferrerPolicy(
                    referrer_policy=cloudfront.HeadersReferrerPolicy.STRICT_ORIGIN_WHEN_CROSS_ORIGIN,
                    override=True,
                ),
                strict_transport_security=cloudfront.ResponseHeadersStrictTransportSecurity(
                    access_control_max_age=Duration.seconds(31536000),
                    include_subdomains=True,
                    override=True,
                ),
                xss_protection=cloudfront.ResponseHeadersXSSProtection(
                    protection=True,
                    mode_block=True,
                    override=True,
                ),
            ),
        )
        api_behavior = dict(
            origin=api_origin,
            viewer_protocol_policy=cloudfront.ViewerProtocolPolicy.REDIRECT_TO_HTTPS,
            allowed_methods=cloudfront.AllowedMethods.ALLOW_GET_HEAD_OPTIONS,
            response_headers_policy=api_headers_policy,
        )
        self.api_distribution = cloudfront.Distribution(
            self, "WxApiDistribution",
            domain_names=["api.wx.jamestannahill.com"],
            certificate=api_cert,
            default_behavior=cloudfront.BehaviorOptions(
                cache_policy=api_cache_policy,
                **api_behavior,
            ),
            additional_behaviors={
                # Health must not sit behind the 5-minute API cache.
                "/health": cloudfront.BehaviorOptions(
                    cache_policy=cloudfront.CachePolicy.CACHING_DISABLED,
                    **api_behavior,
                ),
            },
        )
        cdk.CfnOutput(self, "ApiDistributionDomain", value=self.api_distribution.distribution_domain_name)
