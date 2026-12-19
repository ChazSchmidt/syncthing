// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

/*jslint browser: true, continue: true, plusplus: true */
/*global $: false, angular: false, urlbase: false */

// Controller for the Ratspeak modal (ratspeakModalView.html). It talks to
// /rest/ratspeak/ and polls while the modal is open.
angular.module('syncthing.core')
    .controller('RatspeakController', function ($scope, $http, $timeout) {
        'use strict';

        var modalID = '#ratspeak';
        var pollMs = 5000;
        var timer = null;
        var open = false;

        var rs = {
            loaded: false,
            available: false,
            unavailableReason: '',
            status: {},
            pending: [],
            paired: [],
            enabled: false,     // checkbox model, follows status.enabled
            modeBusy: false,
            modeError: '',
            // One-time PIN entry. The PIN is sent once and cleared from
            // the form right away; it is never stored.
            pin: { needed: false, value: '', error: '', triesLeft: null },
            showAdvanced: false,
            add: { address: '', name: '' },
            addBusy: false,
            addError: '',
            addSent: false,
            codes: {},          // request ID -> code typed by the user
            busy: {},           // request ID -> true while a call is in flight
            errors: {},         // request ID -> last error text
            listError: ''
        };
        $scope.ratspeak = rs;

        function errorText(response) {
            if (response && typeof response.data === 'string' && response.data.trim() !== '') {
                return response.data.trim();
            }
            if (response && response.data && typeof response.data.error === 'string' && response.data.error !== '') {
                return response.data.error;
            }
            if (response && response.status) {
                return 'HTTP ' + response.status;
            }
            return 'Request failed';
        }

        function fetchStatus() {
            return $http.get(urlbase + '/ratspeak/status').then(function (response) {
                rs.loaded = true;
                rs.available = true;
                rs.unavailableReason = '';
                rs.status = response.data || {};
                if (!rs.modeBusy) {
                    rs.enabled = !!rs.status.enabled;
                }
                // Mode is on but waiting for the PIN (for example after a
                // restart with the mode already on).
                if (rs.status.pinRequired && !rs.modeBusy) {
                    rs.pin.needed = true;
                    rs.pin.triesLeft = typeof rs.status.triesLeft === 'number' ? rs.status.triesLeft : null;
                }
            }, function (response) {
                rs.loaded = true;
                rs.available = false;
                rs.unavailableReason = errorText(response);
            });
        }

        function fetchLists() {
            if (!rs.available) {
                return;
            }
            $http.get(urlbase + '/ratspeak/pending').then(function (response) {
                rs.pending = response.data || [];
                rs.listError = '';
                // Forget input state for requests that are gone.
                var ids = {};
                rs.pending.forEach(function (req) { ids[req.id] = true; });
                [rs.codes, rs.busy, rs.errors].forEach(function (m) {
                    Object.keys(m).forEach(function (id) {
                        if (!ids[id]) {
                            delete m[id];
                        }
                    });
                });
            }, function (response) {
                rs.listError = errorText(response);
            });
            $http.get(urlbase + '/ratspeak/paired').then(function (response) {
                rs.paired = response.data || [];
            }, function (response) {
                rs.listError = errorText(response);
            });
        }

        function refresh() {
            return fetchStatus().then(fetchLists);
        }

        // gen invalidates in-flight polls when the modal is closed and
        // reopened, so only one poll loop runs at a time.
        var gen = 0;

        function poll(g) {
            refresh().then(function () {
                if (open && g === gen) {
                    timer = $timeout(function () { poll(g); }, pollMs);
                }
            });
        }

        function start() {
            open = true;
            gen++;
            $timeout.cancel(timer);
            poll(gen);
        }

        function resetPIN() {
            rs.pin = { needed: false, value: '', error: '', triesLeft: null };
        }

        function stop() {
            open = false;
            rs.pin.value = '';
            gen++;
            $timeout.cancel(timer);
            timer = null;
        }

        // The <modal> element is replaced by its template after this
        // controller runs, so listen on the document.
        $(document).on('show.bs.modal.ratspeak', modalID, function (e) {
            if (e.target !== e.currentTarget) {
                return;
            }
            $scope.$evalAsync(start);
        });
        $(document).on('hidden.bs.modal.ratspeak', modalID, function (e) {
            if (e.target !== e.currentTarget) {
                return;
            }
            $scope.$evalAsync(stop);
        });
        $scope.$on('$destroy', function () {
            $(document).off('.ratspeak');
            stop();
        });

        $scope.ratspeakQRURL = function (text) {
            return 'qr/?text=' + encodeURIComponent(text || '');
        };

        function setMode(want, pin) {
            var body = { enabled: want };
            if (want && pin) {
                body.passcode = pin;
            }
            rs.modeBusy = true;
            rs.modeError = '';
            $http.post(urlbase + '/ratspeak/mode', body).then(function (response) {
                rs.status = response.data || rs.status;
                rs.enabled = !!rs.status.enabled;
                resetPIN();
            }, function (response) {
                var d = response && response.data;
                if (want && d && typeof d === 'object' && d.pinRequired) {
                    // Core needs the identity's PIN, or refused the one given.
                    rs.pin.needed = true;
                    rs.pin.error = d.wrongPIN ? (d.error || '') : '';
                    rs.pin.triesLeft = typeof d.triesLeft === 'number' ? d.triesLeft : null;
                } else {
                    rs.modeError = errorText(response);
                }
                rs.enabled = !!rs.status.enabled;
            })['finally'](function () {
                delete body.passcode;
                rs.modeBusy = false;
            });
        }

        $scope.ratspeakSetMode = function () {
            if (!rs.enabled) {
                resetPIN();
            }
            setMode(rs.enabled, '');
        };

        $scope.ratspeakSubmitPIN = function () {
            var pin = rs.pin.value;
            rs.pin.value = '';
            if (!pin) {
                return;
            }
            setMode(true, pin);
        };

        $scope.ratspeakCancelPIN = function () {
            resetPIN();
            rs.enabled = !!rs.status.enabled;
        };

        $scope.ratspeakAddDevice = function (form) {
            rs.addBusy = true;
            rs.addError = '';
            rs.addSent = false;
            $http.post(urlbase + '/ratspeak/pair', {
                address: rs.add.address,
                name: rs.add.name
            }).then(function () {
                rs.add = { address: '', name: '' };
                rs.addSent = true;
                if (form) {
                    form.$setPristine();
                }
                fetchLists();
            }, function (response) {
                rs.addError = errorText(response);
            })['finally'](function () {
                rs.addBusy = false;
            });
        };

        $scope.ratspeakApprove = function (req) {
            rs.busy[req.id] = true;
            delete rs.errors[req.id];
            $http.post(urlbase + '/ratspeak/approve', {
                id: req.id,
                code: rs.codes[req.id] || ''
            }).then(function () {
                delete rs.codes[req.id];
                fetchLists();
            }, function (response) {
                rs.errors[req.id] = errorText(response);
                fetchLists(); // attempts left or request cancelled
            })['finally'](function () {
                delete rs.busy[req.id];
            });
        };

        $scope.ratspeakDeny = function (req) {
            rs.busy[req.id] = true;
            delete rs.errors[req.id];
            $http.post(urlbase + '/ratspeak/deny', { id: req.id }).then(function () {
                fetchLists();
            }, function (response) {
                rs.errors[req.id] = errorText(response);
            })['finally'](function () {
                delete rs.busy[req.id];
            });
        };

        $scope.ratspeakCodeValid = function (req) {
            var code = (rs.codes[req.id] || '').replace(/[\s-]/g, '');
            return code.length === 6;
        };

        $scope.ratspeakIncoming = function () {
            return rs.pending.filter(function (req) { return req.direction === 'incoming'; });
        };

        $scope.ratspeakOutgoing = function () {
            return rs.pending.filter(function (req) { return req.direction !== 'incoming'; });
        };
    });
