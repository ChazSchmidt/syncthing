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
            status: { pairing: {}, owner: { waiting: [] } },
            enabled: false,     // checkbox model, follows status.enabled
            modeBusy: false,
            modeError: '',
            add: { id: '', name: '', code: '' },
            addBusy: false,
            addError: '',
            added: null,        // the last device added, for the result line
            pairBusy: false,
            pairError: '',
            owner: { address: '' },
            ownerBusy: false,
            ownerError: ''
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

        function setStatus(data) {
            var st = data || {};
            st.pairing = st.pairing || {};
            st.owner = st.owner || {};
            st.owner.waiting = st.owner.waiting || [];
            rs.status = st;
            if (!rs.modeBusy) {
                rs.enabled = !!st.enabled;
            }
        }

        function refresh() {
            return $http.get(urlbase + '/ratspeak/status').then(function (response) {
                rs.loaded = true;
                rs.available = true;
                rs.unavailableReason = '';
                setStatus(response.data);
            }, function (response) {
                rs.loaded = true;
                rs.available = false;
                rs.unavailableReason = errorText(response);
            });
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

        function stop() {
            open = false;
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

        // Codes are shown as two groups of three.
        $scope.ratspeakFormatCode = function (code) {
            code = code || '';
            return code.length === 6 ? code.substring(0, 3) + ' ' + code.substring(3) : code;
        };

        $scope.ratspeakSetMode = function () {
            var want = rs.enabled;
            rs.modeBusy = true;
            rs.modeError = '';
            $http.post(urlbase + '/ratspeak/mode', { enabled: want }).then(function (response) {
                rs.modeBusy = false;
                setStatus(response.data);
            }, function (response) {
                rs.modeBusy = false;
                rs.modeError = errorText(response);
                refresh();
            });
        };

        $scope.ratspeakAddDevice = function (form) {
            rs.addBusy = true;
            rs.addError = '';
            rs.added = null;
            $http.post(urlbase + '/ratspeak/device', {
                id: rs.add.id,
                name: rs.add.name,
                code: rs.add.code
            }).then(function (response) {
                rs.added = response.data || {};
                rs.add = { id: '', name: '', code: '' };
                if (form) {
                    form.$setPristine();
                }
                refresh();
            }, function (response) {
                rs.addError = errorText(response);
            })['finally'](function () {
                rs.addBusy = false;
            });
        };

        $scope.ratspeakSetPairing = function (want) {
            rs.pairBusy = true;
            rs.pairError = '';
            $http.post(urlbase + '/ratspeak/pairing', { open: want }).then(function (response) {
                rs.status.pairing = response.data || {};
            }, function (response) {
                rs.pairError = errorText(response);
            })['finally'](function () {
                rs.pairBusy = false;
            });
        };

        $scope.ratspeakSetOwnerLock = function (want) {
            rs.ownerBusy = true;
            rs.ownerError = '';
            $http.post(urlbase + '/ratspeak/owner', {
                enabled: want,
                owner: want ? rs.owner.address : ''
            }).then(function (response) {
                rs.owner.address = '';
                setStatus(response.data);
            }, function (response) {
                rs.ownerError = errorText(response);
            })['finally'](function () {
                rs.ownerBusy = false;
            });
        };
    });
