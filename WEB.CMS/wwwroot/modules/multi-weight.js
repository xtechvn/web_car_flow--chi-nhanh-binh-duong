/**
 * B6 multi-weight panel (SKU / Lần) — Kind 1=Out, 2=Repete, 3=Truck
 */
var _multiWeight = {
    KIND_OUT: 1,
    KIND_REPEAT: 2,
    KIND_TRUCK: 3,

    parseNum: function (text) {
        // Kg nguyên: bỏ mọi dấu ngăn cách ("," hoặc ".") — tránh 8.000 (vi) vs 8,000 (en)
        var s = String(text == null ? '' : text).replace(/[^\d]/g, '').trim();
        if (!s) return null;
        var n = parseFloat(s);
        return isNaN(n) ? null : n;
    },

    fmt: function (n) {
        if (n == null || isNaN(n)) return '';
        return Math.round(Number(n)).toLocaleString('en-US');
    },

    sumPanel: function ($panel) {
        var sum = 0;
        var $inputs = $panel.find('input.mw-weight');
        if ($inputs.length) {
            $inputs.each(function () {
                var n = _multiWeight.parseNum($(this).val());
                if (n != null) sum += n;
            });
            return sum;
        }
        // Đã cân ra: panel readonly (.sku-weight-ro), không còn input
        $panel.find('.sku-weight-ro').each(function () {
            var n = _multiWeight.parseNum($(this).text());
            if (n != null) sum += n;
        });
        if (sum > 0) return sum;
        var totalText = $panel.find('.mw-total b').first().text();
        var fromTotal = _multiWeight.parseNum(totalText);
        return fromTotal != null ? fromTotal : 0;
    },

    /** true nếu panel có ít nhất một giá trị cân (input hoặc readonly). */
    panelHasValue: function ($panel) {
        if (!$panel || !$panel.length) return false;
        if ($panel.find('input.mw-weight').filter(function () {
            return String($(this).val() || '').trim() !== '';
        }).length) return true;
        if ($panel.find('.sku-weight-ro').filter(function () {
            return String($(this).text() || '').trim() !== '';
        }).length) return true;
        var t = _multiWeight.parseNum($panel.find('.mw-total b').first().text());
        return t != null && t > 0;
    },

    renumber: function ($panel) {
        var label = $panel.attr('data-label') || 'SKU';
        $panel.find('.mw-row').each(function (i) {
            $(this).find('.sku-label').text(label + ' ' + (i + 1));
        });
    },

    syncTotal: function ($panel) {
        var sum = _multiWeight.sumPanel($panel);
        $panel.find('.mw-total b').text(_multiWeight.fmt(sum) || '0');
        var kind = parseInt($panel.attr('data-kind'), 10);
        var $row = $panel.closest('tr');
        var id = parseInt($panel.attr('data-vehicle-id') || $row.attr('data-vehicle-id') || '0', 10);
        if (kind === _multiWeight.KIND_OUT) {
            var obdNet = parseFloat($row.attr('data-obd-net'));
            if (isNaN(obdNet)) obdNet = 0;
            var hasVal = _multiWeight.panelHasValue($panel);
            var actualTare = hasVal ? (sum - obdNet) : null;
            $('#TareActual_' + id).text(actualTare == null ? '' : Math.round(actualTare).toLocaleString('en-US'));
            var theoretical = parseFloat($row.attr('data-theoretical-tare'));
            if (isNaN(theoretical)) {
                theoretical = _multiWeight.parseNum($row.find('.em-tare-theory').first().text());
                if (theoretical != null) $row.attr('data-theoretical-tare', String(theoretical));
            }
            if (actualTare == null || theoretical == null || isNaN(theoretical)) $('#TareDiff_' + id).text('—');
            else $('#TareDiff_' + id).text(Math.round(actualTare - theoretical).toLocaleString('en-US'));
            if (typeof _listVehicles !== 'undefined') _listVehicles.RefreshWeightApprove($row, id, actualTare);
        } else if (kind === _multiWeight.KIND_REPEAT) {
            $row.attr('data-net-repeat', sum > 0 ? String(sum) : '');
            if (typeof _listVehicles !== 'undefined') _listVehicles.RefreshWeightApprove($row, id, null);
        } else if (kind === _multiWeight.KIND_TRUCK) {
            $row.attr('data-net-truck', sum > 0 ? String(sum) : '');
            if (typeof _listVehicles !== 'undefined') _listVehicles.RefreshWeightApprove($row, id, null);
        }
        return sum;
    },

    rowHtml: function (label, index, lineId, value, compact) {
        var val = value != null && value !== '' ? _multiWeight.fmt(value) : '';
        var labelHtml = compact ? '' : ('<span class="sku-label">' + label + ' ' + index + '</span>');
        var removeHtml = compact ? '' : '<button type="button" class="sku-remove mw-remove" title="Xóa">&times;</button>';
        return '<div class="sku-row mw-row" data-line-id="' + (lineId || 0) + '">'
            + labelHtml
            + '<input type="text" class="input-form currency mw-weight sku-weight" maxlength="10" inputmode="numeric"'
            + ' oninput="this.value = this.value.replace(/[^0-9]/g, \'\').slice(0,10);"'
            + ' value="' + val + '" data-original="' + val + '" placeholder="kg" />'
            + removeHtml
            + '</div>';
    },

    panelHtml: function (opts) {
        // opts: { vehicleId, kind, label, lines:[{id,weight}], parentFallback, isProcessed, addText, allowAdd, compact }
        // compact (Net cân đầu ra): chỉ ô nhập kg — không SKU / Tổng / Xóa
        var lines = opts.lines || [];
        var label = opts.label || 'SKU';
        var allowAdd = opts.allowAdd !== false;
        var compact = !!opts.compact || Number(opts.kind) === 1;
        var html = '<div class="mw-panel' + (opts.isProcessed ? ' is-processed' : '') + (compact ? ' mw-panel--compact' : '') + '" data-kind="' + opts.kind + '" data-vehicle-id="' + opts.vehicleId + '" data-label="' + label + '"'
            + (allowAdd && !compact ? '' : ' data-allow-add="0"') + '>';
        html += '<div class="mw-lines">';
        if (opts.isProcessed) {
            if (!lines.length && opts.parentFallback > 0) {
                lines = [{ id: 0, weight: opts.parentFallback }];
            }
            for (var i = 0; i < lines.length; i++) {
                html += '<div class="sku-row mw-row is-ro">'
                    + (compact ? '' : ('<span class="sku-label">' + label + ' ' + (i + 1) + '</span>'))
                    + '<span class="sku-weight-ro">' + _multiWeight.fmt(lines[i].weight) + '</span></div>';
            }
        } else {
            if (!lines.length) {
                html += _multiWeight.rowHtml(label, 1, 0, '', compact);
            } else {
                for (var j = 0; j < lines.length; j++) {
                    html += _multiWeight.rowHtml(label, j + 1, lines[j].id, lines[j].weight, compact);
                }
            }
        }
        html += '</div>';
        if (!opts.isProcessed && allowAdd && !compact) {
            html += '<button type="button" class="sku-add mw-add">' + (opts.addText || '+ Thêm') + '</button>';
        }
        var sum = 0;
        for (var k = 0; k < lines.length; k++) sum += Number(lines[k].weight) || 0;
        if (!sum && opts.parentFallback > 0) sum = opts.parentFallback;
        if (!compact) {
            html += '<div class="sku-total mw-total">Tổng: <b>' + (_multiWeight.fmt(sum) || '0') + '</b> kg</div>';
        }
        html += '</div>';
        return html;
    },

    linesFromItem: function (item, kind) {
        var list = item.multiWeightList || item.MultiWeightList || [];
        var out = [];
        for (var i = 0; i < list.length; i++) {
            var k = list[i].weightKind != null ? list[i].weightKind : list[i].WeightKind;
            if (Number(k) !== Number(kind)) continue;
            out.push({
                id: list[i].id != null ? list[i].id : list[i].Id,
                weight: list[i].weight != null ? list[i].weight : list[i].Weight
            });
        }
        out.sort(function (a, b) { return (a.id || 0) - (b.id || 0); });
        return out;
    },

    bindEvents: function () {
        if (_multiWeight._bound) return;
        _multiWeight._bound = true;

        $(document).on('click', '.mw-add', function (e) {
            e.preventDefault();
            var $panel = $(this).closest('.mw-panel');
            if ($panel.attr('data-allow-add') === '0') return;
            // Net cân đầu ra: chỉ 1 SKU
            if (parseInt($panel.attr('data-kind'), 10) === _multiWeight.KIND_OUT) return;
            var label = $panel.attr('data-label') || 'SKU';
            var idx = $panel.find('.mw-row').length + 1;
            $panel.find('.mw-lines').append(_multiWeight.rowHtml(label, idx, 0, ''));
            $panel.find('.mw-row').last().find('input.mw-weight').focus();
        });

        $(document).on('input keyup change', 'input.mw-weight', function () {
            _multiWeight.syncTotal($(this).closest('.mw-panel'));
        });

        $(document).on('blur', 'input.mw-weight', function () {
            var $input = $(this);
            var $row = $input.closest('.mw-row');
            var $panel = $input.closest('.mw-panel');
            var lineId = parseInt($row.attr('data-line-id') || '0', 10);
            var original = $input.attr('data-original') || '';
            var current = $input.val() || '';
            if (current === original) return;
            var weight = _multiWeight.parseNum(current);
            if (weight == null) weight = 0;
            var vehicleId = parseInt($panel.attr('data-vehicle-id'), 10);
            var kind = parseInt($panel.attr('data-kind'), 10);
            if (!vehicleId || !kind) return;

            if (!lineId) {
                if (weight <= 0 && current === '') return;
                $.ajax({
                    url: '/Car/InsertMultiWeight',
                    type: 'post',
                    data: { vehicleInspectionId: vehicleId, weightKind: kind, weight: weight },
                    success: function (result) {
                        if (result && result.status == 0 && result.data) {
                            $row.attr('data-line-id', result.data.id);
                            var formatted = weight > 0 ? _multiWeight.fmt(weight) : '';
                            $input.val(formatted);
                            $input.attr('data-original', formatted);
                            _msgalert.success(result.msg || 'cập nhật thành công');
                            _multiWeight.syncTotal($panel);
                            _multiWeight.renumber($panel);
                        } else {
                            _msgalert.error((result && result.msg) || 'cập nhật không thành công');
                        }
                    },
                    error: function () { _msgalert.error('cập nhật không thành công'); }
                });
                return;
            }

            $.ajax({
                url: '/Car/UpdateMultiWeight',
                type: 'post',
                data: { id: lineId, weight: weight },
                success: function (result) {
                    if (result && result.status == 0) {
                        var formatted = weight > 0 ? _multiWeight.fmt(weight) : '';
                        $input.val(formatted);
                        $input.attr('data-original', formatted);
                        _msgalert.success(result.msg || 'cập nhật thành công');
                        _multiWeight.syncTotal($panel);
                    } else {
                        _msgalert.error((result && result.msg) || 'cập nhật không thành công');
                    }
                },
                error: function () { _msgalert.error('cập nhật không thành công'); }
            });
        });

        $(document).on('click', '.mw-remove', function (e) {
            e.preventDefault();
            var $row = $(this).closest('.mw-row');
            var $panel = $(this).closest('.mw-panel');
            var lineId = parseInt($row.attr('data-line-id') || '0', 10);
            var label = $panel.attr('data-label') || 'SKU';

            var finishRemove = function () {
                $row.remove();
                if (!$panel.find('.mw-row').length) {
                    $panel.find('.mw-lines').append(_multiWeight.rowHtml(label, 1, 0, ''));
                }
                _multiWeight.renumber($panel);
                _multiWeight.syncTotal($panel);
            };

            if (!lineId) {
                finishRemove();
                return;
            }
            $.ajax({
                url: '/Car/DeleteMultiWeight',
                type: 'post',
                data: { id: lineId },
                success: function (result) {
                    if (result && result.status == 0) {
                        _msgalert.success(result.msg || 'cập nhật thành công');
                        finishRemove();
                    } else {
                        _msgalert.error((result && result.msg) || 'cập nhật không thành công');
                    }
                },
                error: function () { _msgalert.error('cập nhật không thành công'); }
            });
        });
    }
};
