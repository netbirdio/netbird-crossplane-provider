/*
Copyright 2020 The Crossplane Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"gopkg.in/alecthomas/kingpin.v2"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	xpv1 "github.com/crossplane/crossplane-runtime/apis/common/v1"
	"github.com/crossplane/crossplane-runtime/pkg/controller"
	"github.com/crossplane/crossplane-runtime/pkg/feature"
	"github.com/crossplane/crossplane-runtime/pkg/logging"
	"github.com/crossplane/crossplane-runtime/pkg/ratelimiter"
	"github.com/crossplane/crossplane-runtime/pkg/resource"

	"github.com/crossplane/netbird-crossplane-provider/apis"
	"github.com/crossplane/netbird-crossplane-provider/apis/v1alpha1"
	netbird "github.com/crossplane/netbird-crossplane-provider/internal/controller"
	auth "github.com/crossplane/netbird-crossplane-provider/internal/controller/nb"
	"github.com/crossplane/netbird-crossplane-provider/internal/controller/settings"
	"github.com/crossplane/netbird-crossplane-provider/internal/features"
)

func main() {
	var (
		app            = kingpin.New(filepath.Base(os.Args[0]), "Netbird support for Crossplane.").DefaultEnvars()
		debug          = app.Flag("debug", "Run with debug logging.").Short('d').Bool()
		leaderElection = app.Flag("leader-election", "Use leader election for the controller manager.").Short('l').Default("false").OverrideDefaultFromEnvar("LEADER_ELECTION").Bool()

		syncInterval     = app.Flag("sync", "How often all resources will be double-checked for drift from the desired state.").Short('s').Default("1h").Duration()
		pollInterval     = app.Flag("poll", "How often individual resources will be checked for drift from the desired state").Default("1m").Duration()
		pollJitter       = app.Flag("poll-jitter", "Maximum random offset added to or subtracted from the poll interval. 0 disables it.").Default("10s").Envar("POLL_JITTER").Duration()
		httpTimeout      = app.Flag("http-timeout", "Timeout for each attempt of a NetBird API GET or HEAD request, and for the OAuth token request. 0 disables it.").Default(auth.DefaultHTTPTimeout.String()).Envar("HTTP_TIMEOUT").Duration()
		httpMaxRetries   = app.Flag("http-max-retries", "Retries of a NetBird API request after the first attempt. POST, PUT and DELETE are retried only on 429. 0 disables retries.").Default(strconv.Itoa(auth.DefaultHTTPMaxRetries)).Envar("HTTP_MAX_RETRIES").Int()
		httpBackoff      = app.Flag("http-backoff", "Delay before the first retry of a NetBird API request. It doubles for each further retry, plus jitter.").Default(auth.DefaultHTTPBackoff.String()).Envar("HTTP_BACKOFF").Duration()
		httpMaxBackoff   = app.Flag("http-max-backoff", "Longest delay between retries. A Retry-After longer than this is not waited for.").Default(auth.DefaultHTTPMaxBackoff.String()).Envar("HTTP_MAX_BACKOFF").Duration()
		httpRetryAfter   = app.Flag("http-honor-retry-after", "Wait as long as a 429 response's Retry-After header asks, for retries within one reconcile.").Default(strconv.FormatBool(auth.DefaultHTTPHonorRetryAfter)).Envar("HTTP_HONOR_RETRY_AFTER").Bool()
		httpRateLimit    = app.Flag("http-rate-limit", "NetBird API requests per second for the whole process, retries included. 0 disables the limit.").Default("0").Envar("HTTP_RATE_LIMIT").Float64()
		httpRateBurst    = app.Flag("http-rate-burst", "NetBird API requests that may be sent at once before --http-rate-limit applies. 0 means ten times the limit, at least 1.").Default("0").Envar("HTTP_RATE_BURST").Int()
		maxReconcileRate = app.Flag("max-reconcile-rate", "The global maximum rate per second at which resources may checked for drift from the desired state.").Default("10").Int()

		namespace                  = app.Flag("namespace", "Namespace used to set as default scope in default secret store config.").Default("crossplane-system").Envar("POD_NAMESPACE").String()
		enableExternalSecretStores = app.Flag("enable-external-secret-stores", "Enable support for ExternalSecretStores.").Default("false").Envar("ENABLE_EXTERNAL_SECRET_STORES").Bool()
		enableManagementPolicies   = app.Flag("enable-management-policies", "Enable support for Management Policies.").Default("true").Envar("ENABLE_MANAGEMENT_POLICIES").Bool()
	)
	kingpin.MustParse(app.Parse(os.Args[1:]))

	zl := zap.New(zap.UseDevMode(*debug))
	log := logging.NewLogrLogger(zl.WithName("netbird-crossplane-provider"))
	if *debug {
		// The controller-runtime runs with a no-op logger by default. It is
		// *very* verbose even at info level, so we only provide it a real
		// logger when we're running in debug mode.
		ctrl.SetLogger(zl)
	}

	cfg, err := ctrl.GetConfig()
	kingpin.FatalIfError(err, "Cannot get API server rest config")

	mgr, err := ctrl.NewManager(ratelimiter.LimitRESTConfig(cfg, *maxReconcileRate), ctrl.Options{
		// SyncPeriod in ctrl.Options has been removed since controller-runtime v0.16.0
		// The recommended way is to move it to cache.Options instead
		Cache: cache.Options{
			SyncPeriod: syncInterval,
		},

		// controller-runtime uses both ConfigMaps and Leases for leader
		// election by default. Leases expire after 15 seconds, with a
		// 10 second renewal deadline. We've observed leader loss due to
		// renewal deadlines being exceeded when under high load - i.e.
		// hundreds of reconciles per second and ~200rps to the API
		// server. Switching to Leases only and longer leases appears to
		// alleviate this.
		LeaderElection:             *leaderElection,
		LeaderElectionID:           "crossplane-leader-election-netbird-crossplane-provider",
		LeaderElectionResourceLock: resourcelock.LeasesResourceLock,
		LeaseDuration:              func() *time.Duration { d := 60 * time.Second; return &d }(),
		RenewDeadline:              func() *time.Duration { d := 50 * time.Second; return &d }(),
	})
	kingpin.FatalIfError(err, "Cannot create controller manager")
	kingpin.FatalIfError(apis.AddToScheme(mgr.GetScheme()), "Cannot add Netbird APIs to scheme")

	o := controller.Options{
		Logger:                  log,
		MaxConcurrentReconciles: *maxReconcileRate,
		PollInterval:            *pollInterval,
		GlobalRateLimiter:       ratelimiter.NewGlobal(*maxReconcileRate),
		Features:                &feature.Flags{},
	}

	if *enableExternalSecretStores {
		o.Features.Enable(features.EnableAlphaExternalSecretStores)
		log.Info("Alpha feature enabled", "flag", features.EnableAlphaExternalSecretStores)

		// Ensure default store config exists.
		kingpin.FatalIfError(resource.Ignore(kerrors.IsAlreadyExists, mgr.GetClient().Create(context.Background(), &v1alpha1.StoreConfig{
			ObjectMeta: metav1.ObjectMeta{
				Name: "default",
			},
			Spec: v1alpha1.StoreConfigSpec{
				// NOTE(turkenh): We only set required spec and expect optional
				// ones to properly be initialized with CRD level default values.
				SecretStoreConfig: xpv1.SecretStoreConfig{
					DefaultScope: *namespace,
				},
			},
		})), "cannot create default store config")
	}

	if *enableManagementPolicies {
		o.Features.Enable(feature.EnableBetaManagementPolicies)
		log.Info("Beta feature enabled", "flag", feature.EnableBetaManagementPolicies)
	}

	settings.PollJitter, err = settings.PollJitterFor(*pollJitter, *pollInterval)
	kingpin.FatalIfError(err, "Invalid --poll-jitter")
	if settings.PollJitter != *pollJitter {
		log.Info("Poll jitter is not smaller than the poll interval, lowering it", "requested", pollJitter.String(), "using", settings.PollJitter.String())
	}

	kingpin.FatalIfError(auth.Configure(auth.HTTPConfig{
		Timeout:         *httpTimeout,
		MaxRetries:      *httpMaxRetries,
		Backoff:         *httpBackoff,
		MaxBackoff:      *httpMaxBackoff,
		HonorRetryAfter: *httpRetryAfter,
		RateLimit:       *httpRateLimit,
		RateBurst:       *httpRateBurst,
	}), "Invalid HTTP client flags")

	kingpin.FatalIfError(netbird.Setup(mgr, o), "Cannot setup Netbird controllers")
	kingpin.FatalIfError(mgr.Start(ctrl.SetupSignalHandler()), "Cannot start controller manager")
}
