$(document).ready(function () {
    _processing_is_loading.init();
    if (typeof _obdToken !== 'undefined') {
        _obdToken.bindEvents();
    }

    // TT đăng kiểm — mở lightbox (tránh inline onclick + JSON quote phá HTML)
    $(document).on('click', '.js-edit-inspection', function (e) {
        e.preventDefault();
        e.stopPropagation();
        if (typeof _inspection === 'undefined' || typeof _inspection.ShowAddOrUpdate !== 'function') {
            if (typeof _msgalert !== 'undefined') _msgalert.error('Chưa load module đăng kiểm');
            return;
        }
        var id = parseInt($(this).attr('data-insp-id'), 10) || 0;
        var plate = $(this).attr('data-plate') || '';
        _inspection.ShowAddOrUpdate(id, plate);
    });
    var input_Processing_Is_Loading_Chua_SL = document.getElementById("input_Processing_Is_Loading_Chua_SL");
    input_Processing_Is_Loading_Chua_SL.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _processing_is_loading.ListProcessingIsLoading();
        }
    });
    var _debounceChuaSL = null;
    input_Processing_Is_Loading_Chua_SL.addEventListener("keyup", function (event) {
        clearTimeout(_debounceChuaSL);
        _debounceChuaSL = setTimeout(function () {
            _processing_is_loading.ListProcessingIsLoading();
        }, 300);
    });
    var input_Processing_Is_Loading_Da_SL = document.getElementById("input_Processing_Is_Loading_Da_SL");
    input_Processing_Is_Loading_Da_SL.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _processing_is_loading.ListProcessingIsLoading_Da_SL();
        }
    });
    var _debounceDaSL = null;
    input_Processing_Is_Loading_Da_SL.addEventListener("keyup", function (event) {
        clearTimeout(_debounceDaSL);
        _debounceDaSL = setTimeout(function () {
            _processing_is_loading.ListProcessingIsLoading_Da_SL();
        }, 300);
    });
    let $menu = null;
    let $currentBtn = null;

    // 🕵️ Lắng nghe sự kiện toàn cục để đóng menu khi cần
    $(window).on('resize.dropdown', function () {
        if ($menu) closeMenu();
    });

    $(document).on('click', '.status-dropdown .dropdown-toggle', function (e) {
        e.stopPropagation();
        const $btn = $(this);
        if ($btn.hasClass("disabled") || $btn.is(":disabled")) return;

        const optsData = $btn.data('options');
        const options = Array.isArray(optsData) ? optsData : JSON.parse(optsData);
        const currentText = $.trim($btn.text());

        if ($menu) closeMenu();
        $currentBtn = $btn;

        $menu = $('<div class="dropdown-menu"><ul></ul></div>');
        const $ul = $menu.find('ul');

        options.forEach(opt => {
            $('<li>')
                .text(opt.text)
                .addClass('status-option')
                .addClass(opt.class) // Giữ nguyên class từ opt
                .attr('data-value', opt.value)
                .toggleClass('active', opt.text === currentText)
                .appendTo($ul);
        });

        // --- 🔧 Tính toán vị trí Absolute Portal ---
        $menu.css({
            position: 'absolute',
            display: 'block',
            visibility: 'hidden',
            zIndex: 999999
        }).appendTo('body');

        const offset = $btn.offset();
        const btnHeight = $btn.outerHeight();
        const menuHeight = $menu.outerHeight() || 250;
        const menuWidth = $menu.outerWidth();
        const winHeight = $(window).height();
        const scrollByWindow = $(window).scrollTop();
        const winWidth = $(window).width();
        const paddingScreen = 20;

        let cssTop = offset.top + btnHeight;
        let cssLeft = offset.left;

        if (offset.left + menuWidth + paddingScreen > winWidth) {
            cssLeft = offset.left + $btn.outerWidth() - menuWidth;
        }

        // Tọa độ tương đối so với viewport để tính Drop-up
        const rectTop = offset.top - scrollByWindow;
        const spaceBelow = winHeight - (rectTop + btnHeight);
        const spaceAbove = rectTop;

        if (spaceBelow < menuHeight + paddingScreen && spaceAbove > spaceBelow) {
            cssTop = offset.top - menuHeight;
            $menu.addClass('drop-up');
        } else {
            $menu.removeClass('drop-up');
        }

        $menu.css({
            top: cssTop,
            left: cssLeft,
            visibility: 'visible' 
        });

        // 🕵️ Lắng nghe cuộn từ tất cả các thẻ cha để đóng menu ngay khi cuộn
        $btn.parents().on('scroll.dropdown', function () {
            closeMenu();
        });
        $(window).on('scroll.dropdown', function () {
            closeMenu();
        });
    });

    $(document).on('click', '.dropdown-menu li', function (e) {
        e.stopPropagation();
        $(this).closest('ul').find('li').removeClass('active');
        $(this).addClass('active');
        if ($menu && $currentBtn) {
            const $active = $(this);
            const text = $active.text();
            const val_TT = $active.attr('data-value');
            const $row = $currentBtn.closest('tr');
            let id_row = 0;
            if ($row.length) {
                const classAttr = $row.attr('class');
                const match = classAttr.match(/CartoFactory_(\d+)/);
                if (match && match[1]) {
                    id_row = match[1];
                }
            }

            const cls = $active.attr('class').split(/\s+/)
                .filter(c => c !== 'active')[0] || '';

            var type = $currentBtn.attr('data-type');
            var vehicleloadtaken = $currentBtn.closest('tr').find('.VehicleLoadTaken').val();
            if (vehicleloadtaken !== undefined && vehicleloadtaken !== "") {
                vehicleloadtaken = vehicleloadtaken.replaceAll(",", "");
            } else {
                vehicleloadtaken = 0;
            }

            switch (type) {
                case '2':
                    _processing_is_loading.UpdateStatus(id_row, val_TT, 10, vehicleloadtaken);
                    $currentBtn
                        .text(text)
                        .removeClass(function (_, old) {
                            return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                        })
                        .addClass(cls);
                    break;

                case '3':
                    _processing_is_loading.UpdateStatus(id_row, val_TT, 11, vehicleloadtaken);
                    $currentBtn
                        .text(text)
                        .removeClass(function (_, old) {
                            return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                        })
                        .addClass(cls);
                    break;

                case '1':
                    _processing_is_loading.UpdateStatus(id_row, val_TT, 2, vehicleloadtaken);
                    $currentBtn
                        .text(text)
                        .removeClass(function (_, old) {
                            return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                        })
                        .addClass(cls);
                    break;

                default:
                    var Status_type = _processing_is_loading.UpdateStatus(id_row, val_TT, 8, vehicleloadtaken);
                    if (Status_type == 0) {
                        $currentBtn
                            .text(text)
                            .removeClass(function (_, old) {
                                return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                            })
                            .addClass(cls);

                        if (val_TT == 1) {
                            $('#dataBody-1').find('.CartoFactory_' + id_row).remove();
                        } else {
                            $('#dataBody-0').find('.CartoFactory_' + id_row).remove();
                        }
                    }
                    break;
            }
        }
        closeMenu();
    });

    // Đóng menu khi click ra ngoài
    $(document).on('click', function () {
        closeMenu();
    });

    function closeMenu() {
        if ($menu) {
            $menu.remove();
            $menu = null;
            if ($currentBtn) $currentBtn.parents().off('scroll.dropdown');
            $(window).off('scroll.dropdown');
            $currentBtn = null;
        }
    }
    const connection = new signalR.HubConnectionBuilder()
        .withUrl("/CarHub", { transport: signalR.HttpTransportType.WebSockets, skipNegotiation: true })
        .withAutomaticReconnect([ 2000, 5000, 10000])
        .build();
    connection.start()
        .then(() => console.log("✅ SignalR connected"))
        .catch(err => console.error(err));
    if (typeof _inspectionRealtime !== 'undefined') _inspectionRealtime.bind(connection);
    const AllCode = [
        { Description: "Thường", CodeValue: "1" },
        { Description: "Xanh", CodeValue: "0" }
    ];
    const AllCode2 = [
        { Description: "Blank", CodeValue: "1" },
        { Description: "Hoàn thành", CodeValue: "0" },
    ];
    const AllCode3 = [
        { Description: "Chưa dặt hàng", CodeValue: "0" },
        { Description: "Chưa chuyển tiền", CodeValue: "1" },
        { Description: "Quá tải", CodeValue: "2" },
    ];
    const AllCode4 = [
        { Description: "Bạc", CodeValue: "0" },
        { Description: "Vàng", CodeValue: "1" },
        { Description: "Kim cương", CodeValue: "2" },
    ];
    // Create a new array of objects in the desired format
    const options = AllCode.map(allcode => ({
        text: allcode.Description,
        value: allcode.CodeValue
    }));
    const options2 = AllCode2.map(allcode2 => ({
        text: allcode2.Description,
        value: allcode2.CodeValue
    }));

    const options3 = AllCode3.map(AllCode3 => ({
        text: AllCode3.Description,
        value: AllCode3.CodeValue
    }));
    const options4 = AllCode4.map(AllCode4 => ({
        text: AllCode4.Description,
        value: AllCode4.CodeValue
    }));
    const jsonString = JSON.stringify(options);
    const jsonString2 = JSON.stringify(options2);
    const jsonString3 = JSON.stringify(options3);
    const jsonString4 = JSON.stringify(options4);
    // Hàm render row
    function arrivalQueueKey(item) {
        var d = item && item.vehicleArrivalDate ? new Date(item.vehicleArrivalDate) : null;
        return d && !isNaN(d.getTime()) ? String(d.getTime()) : String(Number.MAX_SAFE_INTEGER);
    }
    // Đã xử lý B2: sort theo giờ hoàn thành bước 2 (ProcessingIsLoadingDate)
    function processingDoneQueueKey(item) {
        var raw = item && (item.processingIsLoadingDate || item.ProcessingIsLoadingDate || item.vehicleArrivalDate);
        var d = raw ? new Date(raw) : null;
        return d && !isNaN(d.getTime()) ? String(d.getTime()) : String(Number.MAX_SAFE_INTEGER);
    }
    // #19: TT Đăng tài lấy LoadingOrder đã lưu — không đánh lại số khi sort/chuyển list
    function ttDangTaiOf(item) {
        var n = item && (item.loadingOrder != null ? item.loadingOrder : item.LoadingOrder);
        if (n != null && Number(n) > 0) return Number(n);
        var rn = item && (item.recordNumber != null ? item.recordNumber : item.RecordNumber);
        return rn != null ? Number(rn) : '';
    }
    function escAttr(s) {
        return String(s == null ? '' : s)
            .replace(/&/g, '&amp;')
            .replace(/"/g, '&quot;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;');
    }
    function customerCodeHtml(name, id, canEdit) {
        // Hiển thị đúng chuỗi Frontend nhập — không tách từ / chip grid
        var raw = name == null ? '' : String(name);
        var edit = canEdit
            ? '<a class="cursor-pointer js-edit-customer" onclick="_processing_is_loading.AddOrUpdateNamePopup(' + id + ')" title="Chỉnh sửa khách hàng"><i class="icon-edit"></i></a>'
            : '';
        return '<div class="customer-name-wrap"><div class="js-customer-text" title="' + escAttr(raw) + '">' + escAttr(raw) + '</div>' + edit + '</div>';
    }
    function goodsTypeLabel(item) {
        var g = item.goodsType != null ? item.goodsType : item.GoodsType;
        if (g === 1 || g === '1') return 'Hàng xá';
        if (g === 0 || g === '0') return 'Hàng bao';
        return '';
    }
    function goodsTypeSelectHtml(item) {
        var g = item.goodsType != null ? item.goodsType : item.GoodsType;
        var id = item.id != null ? item.id : item.Id;
        var emptySel = (g === null || g === undefined || g === '') ? ' selected' : '';
        var bagSel = (g === 0 || g === '0') ? ' selected' : '';
        var bulkSel = (g === 1 || g === '1') ? ' selected' : '';
        return '<select class="goods-type-select PIL_GoodsType" data-id="' + id + '" title="Phân loại hàng">'
            + (emptySel ? '<option value=""' + emptySel + '>Blank</option>' : '')
            + '<option value="0"' + bagSel + '>Hàng bao</option>'
            + '<option value="1"' + bulkSel + '>Hàng xá</option>'
            + '</select>';
    }
    function inspectionBadgeHtml(item) {
        switch (item.trangThai) {
            case 1: return '<span class="badge badge-warning">Chưa có</span>';
            case 2: return '<span class="badge badge-success">Còn hạn</span>';
            case 3: return '<span class="badge badge-warning">Sắp hết hạn</span>';
            case 4: return '<span class="badge badge-danger">Hết hạn</span>';
            default: return '';
        }
    }
    function renderRow(item) {
        var date = new Date(item.vehicleArrivalDate);
        let formatted = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date) : (
            String(date.getHours()).padStart(2, '0') + ":" +
            String(date.getMinutes()).padStart(2, '0') + " " +
            String(date.getDate()).padStart(2, '0') + "/" +
            String(date.getMonth() + 1).padStart(2, '0') + "/" +
            date.getFullYear());
        var queueKey = arrivalQueueKey(item);
        var html_tt = inspectionBadgeHtml(item);
        var plateEdit = '<a class="cursor-pointer js-edit-plate" style="margin-left:8px;" onclick="_processing_is_loading.AddOrUpdateVehicleNumber(' + item.id + ')" title="Chỉnh sửa biển số xe"><i class="icon-edit"></i></a>';
        var plateAttr = String(item.vehicleNumber || '')
            .replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;');
        var inspEdit = '<a href="javascript:;" class="cursor-pointer js-edit-inspection" style="margin-left:10px;" data-insp-id="' + (item.inspectionId || 0) + '" data-plate="' + plateAttr + '" title="Chỉnh sửa đăng kiểm"><i class="icon-edit"></i></a>';
        var loadVal = (item.vehicleLoadTaken == null || item.vehicleLoadTaken == 0) ? '' : Number(item.vehicleLoadTaken).toLocaleString('en-US');
        var html_input = '<div class=""><p class=""><input type="text" class="input-form VehicleLoadTaken currency" maxlength="8" oninput="this.value = this.value.replace(/[^0-9]/g, \'\').slice(0,8);" placeholder="Nhập trọng lượng" value="' + loadVal + '" /></p></div>';
        // Bug 49: tải trọng xe làm tròn số nguyên (không thập phân)
        var weightMax = item.vehicleWeightMax != null ? Math.round(Number(item.vehicleWeightMax)).toLocaleString('en-US') : '';

        return ''
        + '<tr class="CartoFactory_' + item.id + '" data-queue="' + queueKey + '" data-plate="' + plateAttr + '" data-weight-max="' + (item.vehicleWeightMax != null ? item.vehicleWeightMax : '') + '">'
        + '<td class="pin pin-tt tt-dang-tai">' + ttDangTaiOf(item) + '</td>'
        + '<td class="pin pin-time">' + formatted + '</td>'
        + '<td class="pin pin-plate td-plate"><span class="js-plate-text">' + (item.vehicleNumber || '') + '</span> ' + plateEdit + '</td>'
        + '<td class="js-insp-status-cell"><span class="js-insp-status">' + html_tt + '</span>' + inspEdit + '</td>'
        + '<td class="js-insp-weight-max em-weight-max text-right">' + weightMax + '</td>'
        + '<td class="col-customer">' + customerCodeHtml(item.customerName, item.id, true) + '</td>'
        + '<td class="obd-col">' + (typeof _obdToken !== 'undefined' ? _obdToken.render(item) : '') + '</td>'
        + '<td class="col-tl" style="display:none">' + html_input + '</td>'
        + '<td>' + (item.licenseNumber == null ? '' : item.licenseNumber) + '</td>'
        + '<td>' + (item.protectNotes == null ? '' : item.protectNotes) + '</td>'
        + '<td><textarea class="CS_Note" name="CS_Note">' + (item.csNotes == null ? '' : item.csNotes) + '</textarea></td>'
        + '<td><textarea class="CS_Internal_Note" name="CS_Internal_Note">' + (item.csInternalNotes == null ? '' : item.csInternalNotes) + '</textarea></td>'
        + '<td>' + goodsTypeSelectHtml(item) + '</td>'
        + '<td class="pin pin-nhom"><div class="status-dropdown"><button class="dropdown-toggle " data-type="1" data-options=\'' + jsonString + '\'>' + (item.loadTypeName == null ? '' : item.loadTypeName) + '</button></div></td>'
        + '<td class="pin pin-status"><div class="status-dropdown"><button class="dropdown-toggle " data-options=\'' + jsonString2 + '\'>' + (item.loadingStatusName == null ? '' : item.loadingStatusName) + '</button></div></td>'
        + '</tr>';
    }
    function renderRow_DA_SL(item) {
        var date = new Date(item.vehicleArrivalDate);
        let formatted = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date) : (
            String(date.getHours()).padStart(2, '0') + ":" +
            String(date.getMinutes()).padStart(2, '0') + " " +
            String(date.getDate()).padStart(2, '0') + "/" +
            String(date.getMonth() + 1).padStart(2, '0') + "/" +
            date.getFullYear());
        var queueKey = processingDoneQueueKey(item);
        var html_tt = inspectionBadgeHtml(item);
        // Bug 49: tải trọng xe làm tròn số nguyên (không thập phân)
        var weightMax = item.vehicleWeightMax != null ? Math.round(Number(item.vehicleWeightMax)).toLocaleString('en-US') : '';
        return ''
        + '<tr class="CartoFactory_' + item.id + '" data-queue="' + queueKey + '" data-plate="' + String(item.vehicleNumber || '').replace(/"/g, '&quot;') + '" data-weight-max="' + (item.vehicleWeightMax != null ? item.vehicleWeightMax : '') + '">'
        + '<td class="pin pin-tt tt-dang-tai">' + ttDangTaiOf(item) + '</td>'
        + '<td class="pin pin-time">' + formatted + '</td>'
        + '<td class="pin pin-plate"><span class="js-plate-text">' + (item.vehicleNumber || '') + '</span></td>'
        + '<td class="js-insp-status-cell"><span class="js-insp-status">' + html_tt + '</span></td>'
        + '<td class="js-insp-weight-max em-weight-max text-right">' + weightMax + '</td>'
        + '<td class="col-customer">' + customerCodeHtml(item.customerName, item.id, false) + '</td>'
        + '<td class="obd-col">' + (typeof _obdToken !== 'undefined' ? _obdToken.render(item) : '') + '</td>'
        + '<td class="col-tl" style="display:none">' + (item.vehicleLoadTaken == null ? 0 : Number(item.vehicleLoadTaken).toLocaleString('en-US')) + '</td>'
        + '<td>' + (item.licenseNumber == null ? '' : item.licenseNumber) + '</td>'
        + '<td>' + (item.protectNotes == null ? '' : item.protectNotes) + '</td>'
        + '<td><textarea class="CS_Note" name="CS_Note">' + (item.csNotes == null ? '' : item.csNotes) + '</textarea></td>'
        + '<td><textarea class="CS_Internal_Note" name="CS_Internal_Note">' + (item.csInternalNotes == null ? '' : item.csInternalNotes) + '</textarea></td>'
        + '<td>' + goodsTypeLabel(item) + '</td>'
        + '<td class="pin pin-nhom"><div class=""><p class=" ">' + (item.loadTypeName == null ? '' : item.loadTypeName) + '</p></div></td>'
        + '<td class="pin pin-status"><div class="status-dropdown"><button class="dropdown-toggle " data-options=\'' + jsonString2 + '\'>' + (item.loadingStatusName == null ? '' : item.loadingStatusName) + '</button></div></td>'
        + '</tr>';
    }
    // Hàm sắp xếp lại tbody theo QueueNumber tăng dần
    function sortTable_Da_SL() {
        const tbody = document.getElementById("dataBody-1");
        if (!tbody) return;
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const timeA = parseQueueKey(a.dataset.queue);
            const timeB = parseQueueKey(b.dataset.queue);
            return timeA - timeB; // tăng dần theo giờ hoàn thành bước 2
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }
    function sortTable() {
        const tbody = document.getElementById("dataBody-0");
        if (!tbody) return;
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const timeA = parseQueueKey(a.dataset.queue);
            const timeB = parseQueueKey(b.dataset.queue);
            return timeA - timeB; // tăng dần theo giờ xe đến (hoàn thành B1)
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }

    // Nhận data mới từ server
    connection.off("ListProcessingIsLoading_Da_SL");
    connection.on("ListProcessingIsLoading_Da_SL", function (item) {
        const tbody = document.getElementById("dataBody-1");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow_DA_SL(item));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
    });
    connection.off("ListProcessingIsLoading");
    connection.on("ListProcessingIsLoading", function (item) {
        const tbody = document.getElementById("dataBody-0");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow(item));
        sortTable(); // sắp xếp lại ngay khi thêm
    });
    // B1 Đã xử lý → B2 Chưa xử lý: append realtime (không F5)
    connection.off("ListCartoFactory_Da_SL");
    connection.on("ListCartoFactory_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
        const tbody = document.getElementById("dataBody-0");
        if (!tbody) return;
        tbody.insertAdjacentHTML("beforeend", renderRow(item));
        sortTable();
    });
    connection.off("ListCartoFactory");
    connection.on("ListCartoFactory", function (item) {
        $('#dataBody-0').find('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListCallTheScale_Da_SL");
    connection.on("ListCallTheScale_Da_SL", function (item) {
        $('#dataBody-0').find('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListCallTheScale_0");
    connection.on("ListCallTheScale_0", function (item) {
        const tbody = document.getElementById("dataBody-1");
        tbody.insertAdjacentHTML("beforeend", renderRow_DA_SL(item));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
    });
    connection.off("ListCallTheScale_1");
    connection.on("ListCallTheScale_1", function (item) {
        const tbody = document.getElementById("dataBody-1");
        tbody.insertAdjacentHTML("beforeend", renderRow_DA_SL(item));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
    });
    connection.off("ProcessingIsLoading_khoa");
    connection.on("ProcessingIsLoading_khoa", function (item) {
        const tbody = document.getElementById("dataBody-0");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow(item));
        sortTable(); // sắp xếp lại ngay khi thêm
    });
    connection.onreconnecting(error => {
        console.warn("🔄 Đang reconnect...", error);
    });

    connection.onreconnected(connectionId => {
        console.log("✅ Đã reconnect. Connection ID:", connectionId);
    });

    connection.onclose(error => {
        console.error("❌ Kết nối bị đóng.", error);
    });
    $(document).on('click', '.check-VehicleLoadTaken', function (e) {
        var element_btn = $(this);
        var class_tr = element_btn.closest('tr').attr('class');
        var id = 0;
        var match_tr = class_tr.match(/CartoFactory_(\d+)/);
        if (match_tr && match_tr[1]) {
            id = match_tr[1];
        }
        var vehicleloadtaken = element_btn.closest('td').find('.VehicleLoadTaken').val();
        if (vehicleloadtaken != "") {
            vehicleloadtaken = vehicleloadtaken.replaceAll(",","")
        }
        _processing_is_loading.UpdateVehicleLoad(id, vehicleloadtaken)
    });
    function saveCsNote($textarea, type) {
        var note = $textarea.val();
        var $row = $textarea.closest('tr');
        var classList = $row.attr('class') || '';
        var match = classList.match(/CartoFactory_(\d+)/);
        if (!match) return;
        var id = match[1];
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: 0, type: type, weight: 0, Note: note },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function () {
                _msgalert.error("Lỗi kết nối");
            }
        });
    }
    $(document).on('blur', '.CS_Note', function () {
        saveCsNote($(this), 12);
    });
    $(document).on('blur', '.CS_Internal_Note', function () {
        saveCsNote($(this), 15);
    });
    $(document).on('focus', '.PIL_GoodsType', function () {
        $(this).data('prev-goods-type', $(this).val());
    });
    $(document).on('change', '.PIL_GoodsType', function () {
        var $sel = $(this);
        var id = parseInt($sel.data('id'), 10);
        var val = $sel.val();
        if (!id) return;
        if (val === '' || val === null) return;
        _processing_is_loading.UpdateGoodsType(id, parseInt(val, 10), $sel);
    });
    function parseQueueKey(str) {
        // Ưu tiên ticks/.NET hoặc ms epoch; fallback chuỗi HH:mm dd/MM/yyyy cũ
        if (str == null || str === '') return Number.MAX_SAFE_INTEGER;
        var n = Number(str);
        if (!isNaN(n) && isFinite(n)) return n;
        var parts = String(str).split(' ');
        if (parts.length < 2) return Number.MAX_SAFE_INTEGER;
        var time = parts[0].split(':').map(Number);
        var date = parts[1].split('/').map(Number);
        return new Date(date[2], date[1] - 1, date[0], time[0], time[1]).getTime();
    }

    // Kéo chuột trái trên vùng bảng → scroll ngang (cột không pin dịch chuyển)
    function bindTableDragScroll(el) {
        if (!el || el._pilDragBound) return;
        el._pilDragBound = true;
        el.classList.add('is-drag-scroll');
        var dragging = false;
        var startX = 0;
        var startScroll = 0;
        var moved = false;
        var ignoreSel = 'input, textarea, button, a, select, option, .dropdown-toggle, .dropdown-menu, .obd-token, .status-dropdown, .icon-edit, .js-edit-plate, .js-edit-customer, .obd-token__chip-remove, .obd-token__add, .obd-token__input-clear';

        el.addEventListener('mousedown', function (e) {
            if (e.button !== 0) return;
            if (e.target.closest && e.target.closest(ignoreSel)) return;
            dragging = true;
            moved = false;
            startX = e.pageX;
            startScroll = el.scrollLeft;
            el.classList.add('is-drag-scrolling');
        });

        window.addEventListener('mousemove', function (e) {
            if (!dragging) return;
            var dx = e.pageX - startX;
            if (Math.abs(dx) > 3) moved = true;
            el.scrollLeft = startScroll - dx;
            if (moved) e.preventDefault();
        });

        window.addEventListener('mouseup', function () {
            if (!dragging) return;
            dragging = false;
            el.classList.remove('is-drag-scrolling');
        });

        // Tránh chọn text / click nhầm khi vừa kéo
        el.addEventListener('click', function (e) {
            if (moved) {
                e.preventDefault();
                e.stopPropagation();
                moved = false;
            }
        }, true);
    }

    bindTableDragScroll(document.getElementById('Processing_Is_Loading_Chua_SL'));
    bindTableDragScroll(document.getElementById('Processing_Is_Loading_Da_SL'));
});
var _processing_is_loading = {
    init: function () {
        _processing_is_loading.ListProcessingIsLoading();
        _processing_is_loading.ListProcessingIsLoading_Da_SL();
        $(document).off('click.quickEditSaveB2').on('click.quickEditSaveB2', '.js-quick-edit-save', function (e) {
            e.preventDefault();
            e.stopPropagation();
            _processing_is_loading.AddOrUpdateName();
        });
    },
    ListProcessingIsLoading: function () {
        var model = {
            VehicleNumber: $('#input_Processing_Is_Loading_Chua_SL').val() != undefined && $('#input_Processing_Is_Loading_Chua_SL').val() != "" ? $('#input_Processing_Is_Loading_Chua_SL').val().trim() : "",
            PhoneNumber: $('#input_Processing_Is_Loading_Chua_SL').val() != undefined && $('#input_Processing_Is_Loading_Chua_SL').val() != "" ? $('#input_Processing_Is_Loading_Chua_SL').val().trim() : "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: null,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: null,
            type: 0,
        }
        $.ajax({
            url: "/Car/ListProcessingIsLoading",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#Processing_Is_Loading_Chua_SL').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    ListProcessingIsLoading_Da_SL: function () {
        var model = {
            VehicleNumber: $('#input_Processing_Is_Loading_Da_SL').val() != undefined && $('#input_Processing_Is_Loading_Da_SL').val() != "" ? $('#input_Processing_Is_Loading_Da_SL').val().trim() : "",
            PhoneNumber: $('#input_Processing_Is_Loading_Da_SL').val() != undefined && $('#input_Processing_Is_Loading_Da_SL').val() != "" ? $('#input_Processing_Is_Loading_Da_SL').val().trim() : "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: null,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            type: 1,
        }
        $.ajax({
            url: "/Car/ListProcessingIsLoading",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#Processing_Is_Loading_Da_SL').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    UpdateStatus: function (id, status, type, vehicleloadtaken) {
        var status_type = 0
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: status, type: type, weight:vehicleloadtaken },
            success: function (result) {
                status_type = result.status;
                if (result.status == 0) {
                    _msgalert.success(result.msg)
                    $.magnificPopup.close();
                } else {
                    _msgalert.error(result.msg)
                }
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
        return status_type;
    },
    _editIconHtml: function (kind, id) {
        if (kind === 'plate') {
            return '<a class="cursor-pointer js-edit-plate" style="margin-left:8px;" onclick="_processing_is_loading.AddOrUpdateVehicleNumber(' + id + ')" title="Chỉnh sửa biển số xe"><i class="icon-edit"></i></a>';
        }
        return '<a class="cursor-pointer js-edit-customer" onclick="_processing_is_loading.AddOrUpdateNamePopup(' + id + ')" title="Chỉnh sửa khách hàng"><i class="icon-edit"></i></a>';
    },
    _setCellSaving: function (id, kind, saving) {
        var $row = $('.CartoFactory_' + id);
        if (!$row.length) return;
        if (kind === 'plate') {
            var $edit = $row.find('.js-edit-plate, .cell-save-spin').first();
            if (saving) {
                if ($edit.hasClass('cell-save-spin')) return;
                $edit.replaceWith('<span class="cell-save-spin" title="Đang lưu..."></span>');
            } else {
                $row.find('.cell-save-spin').replaceWith(_processing_is_loading._editIconHtml('plate', id));
            }
            return;
        }
        var $cedit = $row.find('.js-edit-customer, .customer-name-wrap .cell-save-spin').first();
        if (saving) {
            if ($cedit.hasClass('cell-save-spin')) return;
            $cedit.replaceWith('<span class="cell-save-spin" title="Đang lưu..."></span>');
        } else {
            $row.find('.customer-name-wrap .cell-save-spin').replaceWith(_processing_is_loading._editIconHtml('customer', id));
        }
    },
    _applyCellUpdate: function (id, kind, value) {
        var $row = $('.CartoFactory_' + id);
        if (!$row.length) return;
        if (kind === 'plate') {
            var $t = $row.find('.js-plate-text');
            if ($t.length) $t.text(value || '');
            else $row.find('.td-plate').contents().filter(function () { return this.nodeType === 3; }).first().replaceWith(value || '');
            return;
        }
        var raw = value == null ? '' : String(value);
        var $el = $row.find('.js-customer-text');
        if (!$el.length) return;
        $el.attr('title', raw).text(raw);
    },
    UpdateGoodsType: function (id, val, $sel) {
        $.ajax({
            url: '/Car/UpdateStatus',
            type: 'post',
            data: { id: id, status: val, type: 14 },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                } else {
                    _msgalert.error(result.msg);
                    if ($sel && $sel.data('prev-goods-type') != null) {
                        $sel.val($sel.data('prev-goods-type'));
                    }
                }
            },
            error: function () {
                if ($sel && $sel.data('prev-goods-type') != null) {
                    $sel.val($sel.data('prev-goods-type'));
                }
            }
        });
    },
    AddOrUpdateName: function () {
        var $box = $('#magnific-popup-small');
        var id = $box.find('#Id').val() || $box.data('edit-id') || $('#Id').val();
        var kind = $box.data('edit-kind') || ($box.find('#VehicleNumber').length ? 'plate' : 'customer');
        var $name = $box.find('#CustomerName');
        var $plate = $box.find('#VehicleNumber');
        var name = $name.length ? $name.val() : null;
        var VehicleNumber = $plate.length ? $plate.val() : null;
        var status_type = 1;
        if (!id) {
            _msgalert.error('Không xác định được bản ghi');
            return status_type;
        }
        try { $.magnificPopup.close(); } catch (e) { }
        _processing_is_loading._setCellSaving(id, kind, true);
        $.ajax({
            url: "/Car/UpdateName",
            type: "post",
            data: { id: id, name: name, VehicleNumber: VehicleNumber },
            success: function (result) {
                status_type = result.status;
                if (result.status == 0) {
                    var val = kind === 'plate'
                        ? (result.data && result.data.vehicleNumber != null ? result.data.vehicleNumber : VehicleNumber)
                        : (result.data && result.data.customerName != null ? result.data.customerName : name);
                    _processing_is_loading._applyCellUpdate(id, kind, val);
                    _msgalert.success(result.msg || 'Cập nhật thành công');
                } else {
                    _msgalert.error(result.msg || 'Cập nhật không thành công');
                }
                _processing_is_loading._setCellSaving(id, kind, false);
            },
            error: function () {
                _processing_is_loading._setCellSaving(id, kind, false);
                _msgalert.error('Không gọi được API cập nhật, vui lòng thử lại');
            }
        });
        return status_type;
    },
    AddOrUpdateNamePopup: function (id) {
        $('#magnific-popup-small').data('edit-kind', 'customer').data('edit-id', id);
        _magnific.OpenSmallPopup('Cập nhật thông tin khách hàng', '/Car/AddOrUpdateNamePopup', { id: id });
    },
    AddOrUpdateVehicleNumber: function (id) {
        $('#magnific-popup-small').data('edit-kind', 'plate').data('edit-id', id);
        _magnific.OpenSmallPopup('Cập nhật biển số xe', '/Car/AddOrUpdateVehicleNumber', { id: id });
    },
    UpdateVehicleLoad: function (id, vehicleloadtaken) {
        var status_type = 0
        $.ajax({
            url: "/Car/UpdateVehicleLoadTaken",
            type: "post",
            data: { id: id, vehicleloadtaken: vehicleloadtaken },
            success: function (result) {
                status_type = result.status;
                if (result.status == 0) {
                    _msgalert.success(result.msg)
                    $.magnificPopup.close();
                } else {
                    _msgalert.error(result.msg)
                }
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
        return status_type;
    },
}