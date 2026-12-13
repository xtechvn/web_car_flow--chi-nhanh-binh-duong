/**
 * Board nhóm máng (chỉ đọc): tab 1-2 / 3-4 / 5-6 — xe Đã gọi, realtime từ B5 SignalR.
 */
(function () {
    'use strict';

    var DA_GOI = 1;
    var GROUPS = {
        '1-2': [1, 2],
        '3-4': [3, 4],
        '5-6': [5, 6]
    };

    var _tgb = {
        items: [],
        activeGroup: '1-2',
        searchQ: '',
        connection: null,

        init: function () {
            _tgb.bindUi();
            _tgb.load();
            _tgb.bindSignalR();
        },

        bindUi: function () {
            $(document).on('click', '.tgb-tab', function () {
                var g = $(this).attr('data-group');
                if (!g || g === _tgb.activeGroup) return;
                _tgb.activeGroup = g;
                $('.tgb-tab').removeClass('is-active').attr('aria-selected', 'false');
                $(this).addClass('is-active').attr('aria-selected', 'true');
                _tgb.render();
            });

            var timer = null;
            $('#tgb_search').on('input', function () {
                var val = ($(this).val() || '').trim();
                clearTimeout(timer);
                timer = setTimeout(function () {
                    _tgb.searchQ = val;
                    _tgb.render();
                }, 180);
            });
        },

        load: function () {
            $.ajax({
                url: '/ListCar/GetTroughGroupBoardData',
                type: 'post',
                data: { vehicleNumber: '' },
                success: function (res) {
                    _tgb.items = (res && res.status === 0 && Array.isArray(res.data)) ? res.data : [];
                    _tgb.render();
                },
                error: function () {
                    _tgb.items = [];
                    _tgb.renderEmpty('Không tải được dữ liệu');
                }
            });
        },

        troughNo: function (item) {
            var t = item.troughType != null ? item.troughType : item.TroughType;
            var n = parseInt(t, 10);
            return isNaN(n) ? 0 : n;
        },

        isDaGoi: function (item) {
            var s = item.vehicleTroughStatus != null ? item.vehicleTroughStatus : item.VehicleTroughStatus;
            return parseInt(s, 10) === DA_GOI;
        },

        normalizeItem: function (raw) {
            if (!raw) return null;
            var id = raw.id != null ? raw.id : raw.Id;
            if (id == null) return null;
            var trough = raw.troughType != null ? raw.troughType : raw.TroughType;
            var status = raw.vehicleTroughStatus != null ? raw.vehicleTroughStatus : raw.VehicleTroughStatus;
            var obd = raw.obdList || raw.ObdList || [];
            var customer = raw.customerName || raw.CustomerName || raw.firstObdShipToName || raw.FirstObdShipToName || '';
            if (!customer && obd.length) {
                for (var i = 0; i < obd.length; i++) {
                    var nm = (obd[i].shipToPartyName || obd[i].ShipToPartyName || '').trim();
                    if (nm) { customer = nm; break; }
                }
            }
            return {
                id: id,
                stt: raw.stt != null ? raw.stt : (raw.displayStt != null ? raw.displayStt : (raw.loadingOrder || raw.LoadingOrder || raw.recordNumber || raw.RecordNumber || '')),
                vehicleNumber: raw.vehicleNumber || raw.VehicleNumber || '',
                driverName: raw.driverName || raw.DriverName || '',
                phoneNumber: raw.phoneNumber || raw.PhoneNumber || '',
                customerName: customer,
                loadTypeName: raw.loadTypeName || raw.LoadTypeName || '',
                loadType: raw.loadType != null ? raw.loadType : raw.LoadType,
                goodsTypeName: raw.goodsTypeName || raw.GoodsTypeName || '',
                goodsType: raw.goodsType != null ? raw.goodsType : raw.GoodsType,
                troughType: trough,
                note: raw.note != null ? raw.note : (raw.Note || ''),
                vehicleTroughStatus: status,
                vehicleTroughStatusName: raw.vehicleTroughStatusName || raw.VehicleTroughStatusName || '',
                obdList: obd.map(function (o) {
                    return {
                        delivery: o.delivery || o.Delivery || '',
                        shipToPartyName: o.shipToPartyName || o.ShipToPartyName || '',
                        shipToParty: o.shipToParty || o.ShipToParty || ''
                    };
                })
            };
        },

        upsert: function (raw) {
            var item = _tgb.normalizeItem(raw);
            if (!item) return;
            var idx = -1;
            for (var i = 0; i < _tgb.items.length; i++) {
                if (String(_tgb.items[i].id) === String(item.id)) { idx = i; break; }
            }
            if (!_tgb.isDaGoi(item) || _tgb.troughNo(item) < 1 || _tgb.troughNo(item) > 6) {
                if (idx >= 0) _tgb.items.splice(idx, 1);
                _tgb.render();
                return;
            }
            if (idx >= 0) _tgb.items[idx] = item;
            else _tgb.items.push(item);
            _tgb.render();
        },

        remove: function (id) {
            if (id == null) return;
            var before = _tgb.items.length;
            _tgb.items = _tgb.items.filter(function (x) { return String(x.id) !== String(id); });
            if (_tgb.items.length !== before) _tgb.render();
        },

        updateMang: function (carId, newMangId) {
            var n = parseInt(newMangId, 10);
            var idx = -1;
            for (var i = 0; i < _tgb.items.length; i++) {
                if (String(_tgb.items[i].id) === String(carId)) { idx = i; break; }
            }
            if (idx < 0) return;
            if (isNaN(n) || n < 1 || n > 6) {
                _tgb.items.splice(idx, 1);
            } else {
                _tgb.items[idx].troughType = n;
            }
            _tgb.render();
        },

        loadTypeLabel: function (item) {
            if (item.loadTypeName) return item.loadTypeName;
            var g = item.loadType;
            if (g == 0 || g === '0') return 'Xanh';
            if (g == 1 || g === '1') return 'Thường';
            if (g == 2 || g === '2') return 'Đỏ';
            return '';
        },

        goodsTypeLabel: function (item) {
            if (item.goodsTypeName) return item.goodsTypeName;
            var g = item.goodsType;
            if (g == 1 || g === '1') return 'Hàng xá';
            return 'Hàng bao';
        },

        escapeHtml: function (s) {
            return String(s == null ? '' : s)
                .replace(/&/g, '&amp;')
                .replace(/</g, '&lt;')
                .replace(/>/g, '&gt;')
                .replace(/"/g, '&quot;');
        },

        normalizeSearch: function (s) {
            return String(s || '')
                .toLowerCase()
                .normalize('NFD')
                .replace(/[\u0300-\u036f]/g, '')
                .replace(/đ/g, 'd');
        },

        matchSearch: function (it, q) {
            if (!q) return true;
            var nq = _tgb.normalizeSearch(q).trim();
            if (!nq) return true;
            var trough = _tgb.troughNo(it);
            var parts = [
                it.vehicleNumber,
                it.driverName,
                it.phoneNumber,
                it.customerName,
                _tgb.loadTypeLabel(it),
                _tgb.goodsTypeLabel(it),
                it.note,
                trough ? ('mang ' + trough) : '',
                trough ? String(trough) : '',
                it.stt
            ];
            var list = it.obdList || [];
            for (var i = 0; i < list.length; i++) {
                parts.push(list[i].delivery);
                parts.push(list[i].shipToPartyName);
                parts.push(list[i].shipToParty);
            }
            var hay = _tgb.normalizeSearch(parts.join(' '));
            return hay.indexOf(nq) >= 0;
        },

        filtered: function () {
            var allowed = GROUPS[_tgb.activeGroup] || [1, 2];
            var q = _tgb.searchQ || '';
            return _tgb.items.filter(function (it) {
                var t = _tgb.troughNo(it);
                if (allowed.indexOf(t) < 0) return false;
                return _tgb.matchSearch(it, q);
            }).sort(function (a, b) {
                var ta = _tgb.troughNo(a) - _tgb.troughNo(b);
                if (ta !== 0) return ta;
                return (Number(a.stt) || 0) - (Number(b.stt) || 0);
            });
        },

        countForGroup: function (groupKey) {
            var allowed = GROUPS[groupKey] || [];
            var q = _tgb.searchQ || '';
            var n = 0;
            for (var i = 0; i < _tgb.items.length; i++) {
                var it = _tgb.items[i];
                var t = _tgb.troughNo(it);
                if (allowed.indexOf(t) < 0) continue;
                if (!_tgb.matchSearch(it, q)) continue;
                n++;
            }
            return n;
        },

        updateTabCounts: function () {
            $('.tgb-tab').each(function () {
                var g = $(this).attr('data-group');
                var n = _tgb.countForGroup(g);
                $(this).find('.tgb-tab__count').text('(' + n + ')');
            });
        },

        renderEmpty: function (msg) {
            _tgb.updateTabCounts();
            $('#tgb_tbody').html('<tr class="tgb-empty"><td colspan="9">' + _tgb.escapeHtml(msg || 'Không có xe Đã gọi trong nhóm máng này') + '</td></tr>');
        },

        render: function () {
            _tgb.updateTabCounts();
            var rows = _tgb.filtered();
            if (!rows.length) {
                _tgb.renderEmpty();
                return;
            }
            var html = '';
            for (var i = 0; i < rows.length; i++) {
                var it = rows[i];
                var trough = _tgb.troughNo(it);
                var chips = '';
                var list = it.obdList || [];
                for (var j = 0; j < list.length; j++) {
                    var d = list[j].delivery || '';
                    if (!d) continue;
                    chips += '<span class="tgb-obd-chip">' + _tgb.escapeHtml(d) + '</span>';
                }
                var driver = _tgb.escapeHtml(it.driverName || '');
                if (it.phoneNumber) {
                    driver += (driver ? '<br/>' : '') + '<span style="font-size:12px;color:#4b5563">' + _tgb.escapeHtml(it.phoneNumber) + '</span>';
                }
                html += '<tr class="tgb-row" data-id="' + it.id + '" data-trough="' + trough + '">'
                    + '<td>' + _tgb.escapeHtml(it.stt) + '</td>'
                    + '<td><span class="tgb-plate">' + _tgb.escapeHtml(it.vehicleNumber) + '</span></td>'
                    + '<td>' + driver + '</td>'
                    + '<td>' + _tgb.escapeHtml(it.customerName) + '</td>'
                    + '<td>' + _tgb.escapeHtml(_tgb.loadTypeLabel(it)) + '</td>'
                    + '<td>' + _tgb.escapeHtml(_tgb.goodsTypeLabel(it)) + '</td>'
                    + '<td><div class="tgb-obd">' + chips + '</div></td>'
                    + '<td><span class="tgb-mang">Máng ' + trough + '</span></td>'
                    + '<td><div class="tgb-note">' + _tgb.escapeHtml(it.note) + '</div></td>'
                    + '</tr>';
            }
            $('#tgb_tbody').html(html);
        },

        bindSignalR: function () {
            if (typeof signalR === 'undefined') return;
            try {
                var connection = new signalR.HubConnectionBuilder()
                    .withUrl('/CarHub', { transport: signalR.HttpTransportType.WebSockets, skipNegotiation: true })
                    .withAutomaticReconnect()
                    .build();
                _tgb.connection = connection;

                connection.on('ListCarCall', function (item) {
                    _tgb.upsert(item);
                });
                connection.on('ListCarCall_Da_SL', function (item) {
                    var id = item && (item.id != null ? item.id : item.Id);
                    _tgb.remove(id);
                });
                connection.on('ListCarCall_Bo_LUOT', function (item) {
                    var id = item && (item.id != null ? item.id : item.Id);
                    _tgb.remove(id);
                });
                connection.on('UpdateMangStatus', function (oldMangId, newMangId, carId) {
                    _tgb.updateMang(carId, newMangId);
                });

                connection.start().catch(function (err) {
                    console.warn('TroughGroupBoard SignalR failed', err);
                });
            } catch (e) {
                console.warn('TroughGroupBoard SignalR init error', e);
            }
        }
    };

    window._troughGroupBoard = _tgb;
    $(function () { _tgb.init(); });
})();
