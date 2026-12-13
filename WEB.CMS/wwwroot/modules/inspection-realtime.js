/**
 * Cập nhật TT đăng kiểm / K (VehicleWeightMax) / Check tải trọng trên B1·B2·B4·B6
 * khi nhận SignalR "InspectionUpdated" — không reload trang.
 */
var _inspectionRealtime = {
    normalizePlate: function (value) {
        if (value == null) return '';
        return String(value).toUpperCase().replace(/[^0-9A-Z\/]/g, '');
    },
    fmtKg: function (n) {
        if (n == null || n === '' || isNaN(Number(n))) return '';
        return Math.round(Number(n)).toLocaleString('en-US');
    },
    badgeHtml: function (code) {
        switch (parseInt(code, 10)) {
            case 1: return '<span class="badge badge-warning">Chưa có</span>';
            case 2: return '<span class="badge badge-success">Còn hạn</span>';
            case 3: return '<span class="badge badge-warning">Sắp hết hạn</span>';
            case 4: return '<span class="badge badge-danger">Hết hạn</span>';
            default: return '';
        }
    },
    plateFromRow: function ($row) {
        var raw = $row.attr('data-plate')
            || $row.find('.js-plate-text').first().text()
            || $row.find('.em-plate').first().text()
            || $row.find('td.pin-plate, td.td-plate').first().text()
            || '';
        return _inspectionRealtime.normalizePlate(raw);
    },
    findRowsByPlate: function (plate) {
        var key = _inspectionRealtime.normalizePlate(plate);
        if (!key) return $();
        return $('tr[class*="CartoFactory_"], tr[data-vehicle-id], tr[data-id]').filter(function () {
            return _inspectionRealtime.plateFromRow($(this)) === key;
        });
    },
    applyStatus: function ($row, trangThai) {
        var html = _inspectionRealtime.badgeHtml(trangThai);
        if (!html) return;
        var $slot = $row.find('.js-insp-status').first();
        if ($slot.length) {
            $slot.html(html);
            return;
        }
        // Fallback B1/B2: ô có badge đăng kiểm
        var $badge = $row.find('td .badge').filter(function () {
            var t = $(this).text().trim();
            return t === 'Chưa có' || t === 'Còn hạn' || t === 'Sắp hết hạn' || t === 'Hết hạn';
        }).first();
        if ($badge.length) $badge.replaceWith(html);
    },
    applyWeightMaxAndCheck: function ($row, weightMax) {
        if (weightMax == null || weightMax === '') return;
        var maxNum = Number(weightMax);
        if (isNaN(maxNum)) return;
        $row.attr('data-weight-max', String(maxNum));
        // Cập nhật mọi ô K trên dòng (tránh lệch khi SSR/realtime có nhiều selector)
        $row.find('.js-insp-weight-max, .em-weight-max, .vehicle-weight-max-stack').each(function () {
            var $maxCell = $(this);
            if (_inspectionRealtime.isSafeWeightMaxCell($maxCell)) {
                $maxCell.text(_inspectionRealtime.fmtKg(maxNum));
            }
        });

        var obdNet = parseFloat($row.attr('data-obd-net'));
        if (isNaN(obdNet)) {
            var netText = $row.find('.obd-token__total-value, .em-net, .obd-net-weight-stack').first().text();
            obdNet = parseFloat(String(netText || '').replace(/,/g, '')) || 0;
        }
        var check = maxNum - obdNet;
        var $check = $row.find('[data-check], .em-check').first();
        if ($check.length) {
            $check.text(_inspectionRealtime.fmtKg(check));
            $check.toggleClass('is-warn', check < 0);
            $check.toggleClass('check-load', true);
        }
        if (typeof _listVehicles !== 'undefined' && typeof _listVehicles.RefreshWeightApprove === 'function') {
            var id = parseInt($row.attr('data-vehicle-id') || $row.attr('data-id') || '0', 10);
            _listVehicles.RefreshWeightApprove($row, id, null);
        }
    },
    /** Chỉ ghi K vào ô đã gắn class tải trọng — không fallback next(td) (B1: ô sau TT ĐK = Tình trạng xe). */
    isSafeWeightMaxCell: function ($cell) {
        if (!$cell || !$cell.length) return false;
        if ($cell.find('.status-dropdown, .dropdown-toggle, select, textarea, input').length) return false;
        if ($cell.hasClass('js-insp-status-cell') || $cell.find('.js-insp-status, .js-edit-inspection').length) return false;
        return true;
    },
    applyProcessingWeight: function ($row, weightMax) {
        if (weightMax == null || weightMax === '') return;
        $row.find('.js-insp-weight-max, .em-weight-max, .vehicle-weight-max-stack').each(function () {
            var $cell = $(this);
            if (_inspectionRealtime.isSafeWeightMaxCell($cell)) {
                $cell.text(_inspectionRealtime.fmtKg(weightMax));
            }
        });
    },
    apply: function (payload) {
        if (!payload) return;
        var plate = payload.vehicleNumber || payload.VehicleNumber || payload.plateKey || payload.PlateKey;
        var trangThai = payload.trangThai != null ? payload.trangThai : payload.TrangThai;
        var weightMax = payload.vehicleWeightMax != null ? payload.vehicleWeightMax : payload.VehicleWeightMax;
        var inspId = payload.inspectionId != null ? payload.inspectionId : payload.InspectionId;
        var $rows = _inspectionRealtime.findRowsByPlate(plate);
        if (!$rows.length) return;
        $rows.each(function () {
            var $row = $(this);
            if (inspId) {
                $row.find('.js-edit-inspection').attr('data-insp-id', inspId);
            }
            // B1 CartoFactory: chỉ cập nhật badge TT đăng kiểm — không đụng droplist Tình trạng xe
            _inspectionRealtime.applyStatus($row, trangThai);
            var hasWeightUi = $row.find('.js-insp-weight-max, .em-weight-max, .vehicle-weight-max-stack, [data-check], .em-check').length > 0;
            if (hasWeightUi) {
                _inspectionRealtime.applyWeightMaxAndCheck($row, weightMax);
                _inspectionRealtime.applyProcessingWeight($row, weightMax);
            }
        });
    },
    bind: function (connection) {
        if (!connection || connection.__inspectionRealtimeBound) return;
        connection.__inspectionRealtimeBound = true;
        connection.on('InspectionUpdated', function (payload) {
            try {
                _inspectionRealtime.apply(payload);
            } catch (e) {
                console.warn('InspectionUpdated apply failed', e);
            }
        });
    }
};
